/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package com.sleepycat.je.rep.impl.node;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.sleepycat.je.EnvironmentConfig;
import com.sleepycat.je.rep.QuorumPolicy;
import com.sleepycat.je.rep.RepInternal;
import com.sleepycat.je.rep.ReplicatedEnvironment;
import com.sleepycat.je.rep.ReplicationConfig;
import com.sleepycat.je.rep.ReplicationMutableConfig;
import com.sleepycat.je.rep.impl.RepImpl;
import com.sleepycat.je.utilint.TestHookAdapter;

public class RepNodeHelperAddressTest {
    @Rule
    public final TemporaryFolder envHome = new TemporaryFolder();

    @Test(timeout = 30000)
    public void refreshedHelpersAreCheckedBeforeQuery() throws Exception {
        /* Reserve a helper port without listening, so discovery must retry. */
        try (Socket helperSocket = new Socket()) {
            helperSocket.bind(new InetSocketAddress("127.0.0.1", 0));
            final int helperPort = helperSocket.getLocalPort();
            final int nodePort;
            try (ServerSocket nodeSocket = new ServerSocket(0)) {
                nodePort = nodeSocket.getLocalPort();
            }
            final ReplicationConfig repConfig = new ReplicationConfig(
                "helperTestGroup", "node1", "127.0.0.1:" + nodePort);
            repConfig.setHelperHosts("127.0.0.1:" + helperPort);
            final EnvironmentConfig envConfig = new EnvironmentConfig();
            envConfig.setAllowCreate(true);
            envConfig.setTransactional(true);

            try (ReplicatedEnvironment env = RepInternal.createDetachedEnv(
                     envHome.getRoot(), repConfig, envConfig)) {
                final RepImpl repImpl = RepInternal.getNonNullRepImpl(env);
                final AtomicInteger queries = new AtomicInteger();
                RepNode.queryGroupForMembershipBeforeQueryForMaster =
                    new TestHookAdapter<String>() {
                        @Override
                        public void doHook(String nodeName) {
                            assertEquals("Refreshed mixed addresses must be " +
                                         "rejected before the second query",
                                         1, queries.incrementAndGet());
                        }
                    };
                RepNode.queryGroupForMembershipBeforeSleepHook =
                    new TestHookAdapter<String>() {
                        @Override
                        public void doHook(String nodeName) {
                            /* Change the next lookup without JVM DNS state. */
                            repImpl.setRepMutableConfig(
                                new ReplicationMutableConfig().setHelperHosts(
                                    "192.0.2.1:" + helperPort));
                        }
                    };
                try {
                    repImpl.joinGroup(null, QuorumPolicy.SIMPLE_MAJORITY);
                    fail("Expected mixed loopback addresses to be rejected");
                } catch (IllegalArgumentException expected) {
                    assertTrue(expected.getMessage(),
                               expected.getMessage().contains(
                                   "Such mixing of addresses within a group " +
                                   "is not allowed"));
                    assertEquals(1, queries.get());
                } finally {
                    RepNode.queryGroupForMembershipBeforeQueryForMaster = null;
                    RepNode.queryGroupForMembershipBeforeSleepHook = null;
                }
            }
        }
    }
}

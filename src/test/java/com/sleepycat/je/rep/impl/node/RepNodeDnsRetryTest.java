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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeFalse;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.Security;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.sleepycat.je.EnvironmentConfig;
import com.sleepycat.je.rep.QuorumPolicy;
import com.sleepycat.je.rep.RepInternal;
import com.sleepycat.je.rep.ReplicatedEnvironment;
import com.sleepycat.je.rep.ReplicationConfig;
import com.sleepycat.je.rep.impl.RepImpl;
import com.sleepycat.je.utilint.TestHookAdapter;

public class RepNodeDnsRetryTest {
    @Rule
    public final TemporaryFolder files = new TemporaryFolder();

    @Test
    public void localDnsFailureDoesNotStopDiscovery() throws Exception {
        /* jdk.net.hosts.file is available from JDK 9, not in JDK 8. */
        assumeFalse("Requires the JDK 9+ hosts-file resolver",
                    System.getProperty("java.specification.version")
                          .startsWith("1."));
        final Path hosts = files.newFile("hosts").toPath();
        writeHosts(hosts, true);
        final File output = files.newFile("child.log");
        /* Isolate resolver selection and DNS-cache policy from Surefire. */
        final Process child = new ProcessBuilder(
            new File(System.getProperty("java.home"), "bin/java").getPath(),
            "-ea", "-Djdk.net.hosts.file=" + hosts,
            "-cp", System.getProperty("surefire.test.class.path",
                                      System.getProperty("java.class.path")),
            RepNodeDnsRetryTest.class.getName(),
            files.getRoot().getPath(), hosts.toString())
            .redirectErrorStream(true).redirectOutput(output).start();
        try {
            assertTrue("DNS scenario timed out",
                       child.waitFor(30, TimeUnit.SECONDS));
            final String log = new String(Files.readAllBytes(output.toPath()),
                                          StandardCharsets.UTF_8);
            assertEquals(log, 0, child.exitValue());
            assertTrue(log, log.contains("DNS_RETRY_RECOVERED"));
        } finally {
            child.destroyForcibly();
            child.waitFor();
        }
    }

    private static void writeHosts(Path hosts, boolean localResolves) {
        final String contents = localResolves ?
            "127.0.0.1 localhost local-node.test\n" :
            "127.0.0.1 localhost\n";
        try {
            Files.write(hosts, contents.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Run in a separate JVM so DNS configuration cannot affect other tests. */
    public static void main(String[] args) throws Exception {
        Security.setProperty("networkaddress.cache.ttl", "0");
        Security.setProperty("networkaddress.cache.negative.ttl", "0");
        final Path hosts = Paths.get(args[1]);
        final File envHome = Files.createDirectory(
            Paths.get(args[0], "env")).toFile();
        try (Socket helper = new Socket()) {
            helper.bind(new InetSocketAddress("127.0.0.1", 0));
            final int nodePort;
            try (ServerSocket reservation = new ServerSocket(0)) {
                nodePort = reservation.getLocalPort();
            }
            final ReplicationConfig repConfig = new ReplicationConfig(
                "dnsTestGroup", "node1", "local-node.test:" + nodePort);
            repConfig.setHelperHosts("127.0.0.1:" + helper.getLocalPort());
            final EnvironmentConfig envConfig = new EnvironmentConfig();
            envConfig.setAllowCreate(true);
            envConfig.setTransactional(true);
            try (ReplicatedEnvironment env = RepInternal.createDetachedEnv(
                     envHome, repConfig, envConfig)) {
                final RepImpl repImpl = RepInternal.getNonNullRepImpl(env);
                final AtomicInteger queries = new AtomicInteger();
                final AtomicInteger sleeps = new AtomicInteger();
                final RuntimeException stop =
                    new RuntimeException("Reached retry after DNS recovery");
                RepNode.queryGroupForMembershipBeforeQueryForMaster =
                    new TestHookAdapter<String>() {
                        @Override
                        public void doHook(String nodeName) {
                            final int attempt = queries.incrementAndGet();
                            assertEquals(attempt == 2,
                                         repImpl.getSocket().isUnresolved());
                            if (attempt == 3) {
                                throw stop;
                            }
                        }
                    };
                RepNode.queryGroupForMembershipBeforeSleepHook =
                    new TestHookAdapter<String>() {
                        @Override
                        public void doHook(String nodeName) {
                            final int attempt = sleeps.incrementAndGet();
                            assertTrue(attempt <= 2);
                            writeHosts(hosts, attempt == 2);
                            assertEquals(attempt == 1,
                                         repImpl.getSocket().isUnresolved());
                        }
                    };
                try {
                    repImpl.joinGroup(null, QuorumPolicy.SIMPLE_MAJORITY);
                    fail("Discovery should reach the recovery hook");
                } catch (RuntimeException expected) {
                    if (expected != stop) {
                        throw expected;
                    }
                    assertEquals(3, queries.get());
                    assertEquals(2, sleeps.get());
                    assertFalse(repImpl.getSocket().isUnresolved());
                    System.out.println("DNS_RETRY_RECOVERED");
                } finally {
                    writeHosts(hosts, true);
                    RepNode.queryGroupForMembershipBeforeQueryForMaster = null;
                    RepNode.queryGroupForMembershipBeforeSleepHook = null;
                }
            }
        }
    }
}

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "CLucene.h"
#include "CLucene/index/FieldConfig.h"
#include "CLucene/index/IndexVersion.h"
#include "CLucene/index/IndexWriter.h"
#include "CLucene/store/IndexInput.h"
#include "store/MockRAMDirectory.h"
#include "test.h"

CL_NS_USE(index)
CL_NS_USE(store)

namespace {

// FieldInfos::OMIT_NORMS in the .fnm field bits.
constexpr uint8_t kOmitNormsBit = 0x10;

// Documents of the test, by row: std::nullopt is a NULL row, which Doris adds as a document
// without the field. Rows 0, 7, 14, ... are NULL, rows 11, 22, ... hold "", and every other row
// holds "common" and up to 39 more words, so the norms include lengths above 23, which the norm
// byte rounds, and the postings of "common" span many skip blocks.
std::vector<std::optional<std::string>> sparseNormsDocuments(int32_t rows) {
    const char* words[] = {"alpha", "beta", "gamma", "delta"};
    std::vector<std::optional<std::string>> documents;
    for (int32_t row = 0; row < rows; ++row) {
        if (row % 7 == 0) {
            documents.emplace_back(std::nullopt);
            continue;
        }
        std::string value;
        if (row % 11 != 0) {
            value = "common";
            for (int32_t i = 0; i < row % 40; ++i) {
                value += ' ';
                value += words[(row + i) % 4];
            }
        }
        documents.emplace_back(value);
    }
    return documents;
}

void writeSparseNormsIndex(Directory& dir, const std::vector<std::optional<std::string>>& documents,
                           bool sparseNorms, int32_t maxBufferedDocs) {
    lucene::analysis::SimpleAnalyzer<char> analyzer;
    analyzer.set_stopwords(nullptr);
    lucene::util::SStringReader<char> reader;
    lucene::document::Document doc;
    auto* field = _CLNEW lucene::document::Field(
            _T("body"),
            lucene::document::Field::STORE_NO | lucene::document::Field::INDEX_TOKENIZED);
    field->setOmitTermFreqAndPositions(false);
    field->setIndexVersion(IndexVersion::kV4);
    if (sparseNorms) {
        field->updateFlag(FlagBits::SPARSE_NORMS);
    }
    doc.add(*field);
    IndexWriter writer(&dir, &analyzer, true);
    writer.setMaxBufferedDocs(maxBufferedDocs);
    writer.setRAMBufferSizeMB(512);
    writer.setMergeFactor(1000000000);
    writer.setUseCompoundFile(false);
    for (const auto& value : documents) {
        if (!value.has_value()) {
            writer.addNullDocument(&doc);
            continue;
        }
        reader.init(value->data(), value->size(), false);
        field->setValue(analyzer.tokenStream(field->name(), &reader), true);
        writer.addDocument(&doc);
    }
    writer.close();
}

std::vector<std::string> listFiles(Directory& dir) {
    std::vector<std::string> files;
    dir.list(&files);
    return files;
}

bool hasFileEnding(const std::vector<std::string>& files, const std::string& extension) {
    return std::any_of(files.begin(), files.end(), [&](const std::string& file) {
        return file.size() >= extension.size() &&
               file.compare(file.size() - extension.size(), extension.size(), extension) == 0;
    });
}

std::string readFile(Directory& dir, const std::string& name) {
    IndexInput* input = dir.openInput(name.c_str());
    std::string bytes(input->length(), '\0');
    input->readBytes(reinterpret_cast<uint8_t*>(&bytes[0]), static_cast<int32_t>(bytes.size()));
    input->close();
    _CLDELETE(input);
    return bytes;
}

// The postings files, which carry the block-max data computed from the norms.
std::map<std::string, std::string> postingsFiles(Directory& dir) {
    std::map<std::string, std::string> files;
    for (const auto& file : listFiles(dir)) {
        for (const char* extension : {".frq", ".prx", ".tis", ".tii"}) {
            if (hasFileEnding({file}, extension)) {
                files[file] = readFile(dir, file);
            }
        }
    }
    return files;
}

struct NormsView {
    bool hasNorms = false;
    std::optional<uint64_t> tokenCount;
    // through norms(field, bytes) before anything is cached, then through norms(field)
    std::vector<uint8_t> copied;
    std::vector<uint8_t> cached;
};

NormsView readNorms(Directory& dir) {
    NormsView view;
    IndexReader* reader = IndexReader::open(&dir);
    view.hasNorms = reader->hasNorms(_T("body"));
    view.tokenCount = reader->sumTotalTermFreq(_T("body"));
    view.copied.assign(reader->maxDoc(), 0);
    reader->norms(_T("body"), view.copied.data());
    const uint8_t* cached = reader->norms(_T("body"));
    view.cached.assign(cached, cached + reader->maxDoc());
    reader->close();
    _CLDELETE(reader);
    return view;
}

// The field bits of the single field in each .fnm file: field count, field name, field bits.
std::vector<uint8_t> fnmFieldBits(Directory& dir) {
    std::vector<uint8_t> bits;
    for (const auto& file : listFiles(dir)) {
        if (!hasFileEnding({file}, ".fnm")) {
            continue;
        }
        IndexInput* input = dir.openInput(file.c_str());
        input->readVInt();
        TCHAR* name = input->readString();
        _CLDELETE_CARRAY(name);
        bits.push_back(input->readByte());
        input->close();
        _CLDELETE(input);
    }
    return bits;
}

void assertSameNorms(CuTest* tc, const NormsView& dense, const NormsView& sparse,
                     size_t documents) {
    CuAssertTrue(tc, dense.hasNorms);
    CuAssertTrue(tc, sparse.hasNorms);
    CuAssertTrue(tc, dense.tokenCount.has_value());
    CuAssertTrue(tc, dense.tokenCount == sparse.tokenCount);
    CuAssertIntEquals(tc, _T("norms of every document"), documents, dense.copied.size());
    CuAssertTrue(tc, dense.copied == dense.cached);
    CuAssertTrue(tc, dense.copied == sparse.copied);
    CuAssertTrue(tc, dense.cached == sparse.cached);
}

void TestSparseNormsDecodeToDenseNorms(CuTest* tc) {
    const auto documents = sparseNormsDocuments(3000);
    // one segment, then three: 1000 buffered documents flush the norms buffers twice
    for (int32_t maxBufferedDocs : {-1, 1000}) {
        RAMDirectory dense;
        RAMDirectory sparse;
        writeSparseNormsIndex(dense, documents, false, maxBufferedDocs);
        writeSparseNormsIndex(sparse, documents, true, maxBufferedDocs);

        CuAssertTrue(tc, hasFileEnding(listFiles(dense), ".nrm"));
        CuAssertTrue(tc, !hasFileEnding(listFiles(dense), ".nrs"));
        CuAssertTrue(tc, hasFileEnding(listFiles(sparse), ".nrs"));
        CuAssertTrue(tc, !hasFileEnding(listFiles(sparse), ".nrm"));

        const NormsView denseNorms = readNorms(dense);
        assertSameNorms(tc, denseNorms, readNorms(sparse), documents.size());
        // Only a freshly written index is checked for a token count: index compaction before
        // the token-count fix wrote the whole total into the first destination and 0 elsewhere.
        CuAssertTrue(tc, *denseNorms.tokenCount > 0);
        // equal norms must not be equal by being all defaults: the lengths 1 to 40 encode apart
        std::vector<uint8_t> distinct = denseNorms.copied;
        std::sort(distinct.begin(), distinct.end());
        distinct.erase(std::unique(distinct.begin(), distinct.end()), distinct.end());
        CuAssertTrue(tc, distinct.size() > 20);

        const auto densePostings = postingsFiles(dense);
        CuAssertTrue(tc, !densePostings.empty());
        CuAssertTrue(tc, densePostings == postingsFiles(sparse));

        dense.close();
        sparse.close();
    }
}

// A reader that does not know FlagBits::SPARSE_NORMS takes omitNorms from the field bits alone, so
// the sparse field must carry OMIT_NORMS: that reader then sees no norms instead of decoding .nrs
// as dense norms.
void TestSparseNormsHiddenFromOlderReaders(CuTest* tc) {
    const auto documents = sparseNormsDocuments(100);
    RAMDirectory dense;
    RAMDirectory sparse;
    writeSparseNormsIndex(dense, documents, false, -1);
    writeSparseNormsIndex(sparse, documents, true, -1);
    for (uint8_t bits : fnmFieldBits(dense)) {
        CuAssertIntEquals(tc, _T("dense norms are not omitted"), 0, bits & kOmitNormsBit);
    }
    const auto sparseBits = fnmFieldBits(sparse);
    CuAssertTrue(tc, !sparseBits.empty());
    for (uint8_t bits : sparseBits) {
        CuAssertIntEquals(tc, _T("sparse norms look omitted"), kOmitNormsBit, bits & kOmitNormsBit);
    }
    dense.close();
    sparse.close();
}

std::vector<NormsView> compactTwoSources(Directory& source0, Directory& source1,
                                         std::vector<std::vector<std::string>>* destinationFiles) {
    MockRAMDirectory destination0;
    MockRAMDirectory destination1;
    destination0.setRandomIOExceptionRate(0.0, 0);
    destination1.setRandomIOExceptionRate(0.0, 0);
    RAMDirectory scratch;
    lucene::analysis::SimpleAnalyzer<char> analyzer;
    IndexWriter writer(&scratch, &analyzer, true);
    std::vector<Directory*> sources {&source0, &source1};
    std::vector<Directory*> destinations {&destination0, &destination1};
    // the 100 documents of each source alternate between the destinations
    std::vector<std::vector<std::pair<uint32_t, uint32_t>>> mapping(2);
    for (uint32_t source = 0; source < 2; ++source) {
        for (uint32_t doc = 0; doc < 100; ++doc) {
            mapping[source].emplace_back(doc % 2, source * 50 + doc / 2);
        }
    }
    writer.indexCompaction(sources, destinations, mapping, {100, 100});
    writer.close();
    std::vector<NormsView> norms;
    for (auto* destination : destinations) {
        destinationFiles->push_back(listFiles(*destination));
        norms.push_back(readNorms(*destination));
    }
    return norms;
}

// Index compaction reads sparse and dense sources alike and writes dense norms, so a mixed set of
// sources merges to the same norms as dense sources.
void TestCompactionMergesSparseNormsSources(CuTest* tc) {
    const auto documents = sparseNormsDocuments(100);
    RAMDirectory dense0;
    RAMDirectory dense1;
    RAMDirectory sparse1;
    writeSparseNormsIndex(dense0, documents, false, -1);
    writeSparseNormsIndex(dense1, documents, false, -1);
    writeSparseNormsIndex(sparse1, documents, true, -1);

    std::vector<std::vector<std::string>> denseFiles;
    std::vector<std::vector<std::string>> mixedFiles;
    const auto fromDense = compactTwoSources(dense0, dense1, &denseFiles);
    const auto fromMixed = compactTwoSources(dense0, sparse1, &mixedFiles);
    for (size_t i = 0; i < fromDense.size(); ++i) {
        CuAssertTrue(tc, hasFileEnding(mixedFiles[i], ".nrm"));
        CuAssertTrue(tc, !hasFileEnding(mixedFiles[i], ".nrs"));
        assertSameNorms(tc, fromDense[i], fromMixed[i], 100);
    }
    dense0.close();
    dense1.close();
    sparse1.close();
}

} // namespace

CuSuite* testSparseNorms() {
    CuSuite* suite = CuSuiteNew(_T("CLucene Sparse Norms Test"));
    SUITE_ADD_TEST(suite, TestSparseNormsDecodeToDenseNorms);
    SUITE_ADD_TEST(suite, TestSparseNormsHiddenFromOlderReaders);
    SUITE_ADD_TEST(suite, TestCompactionMergesSparseNormsSources);
    return suite;
}

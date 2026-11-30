#include <cstring>
#include <exception>
#include <string>

#include "CLucene/_ApiHeader.h"
#include "CLucene/search/Similarity.h"
#include "_SparseNorms.h"

CL_NS_USE(store)
CL_NS_DEF(index)

namespace {
constexpr uint8_t HEADER[] = {'N', 'R', 'S', 1};
constexpr int32_t HEADER_LENGTH = sizeof(HEADER);
} // namespace

const char* SparseNorms::EXTENSION = "nrs";

uint8_t SparseNorms::defaultNorm() {
    // SDocumentsWriter fills a dense .nrm file with this byte for documents without the field.
    return CL_NS(search)::Similarity::encodeNorm(1);
}

void SparseNorms::writeHeader(IndexOutput* out) {
    out->writeBytes(HEADER, HEADER_LENGTH);
}

void SparseNorms::writeField(IndexOutput* out, int64_t totalTermCount, roaring::Roaring& docs,
                             const std::vector<uint8_t>& norms) {
    if (docs.cardinality() != norms.size()) {
        _CLTHROWA(CL_ERR_IllegalState, "sparse norms: documents and norms differ in number");
    }
    docs.runOptimize();
    std::vector<char> bitmap(docs.getSizeInBytes(true));
    docs.write(bitmap.data(), true);

    out->writeLong(totalTermCount);
    out->writeVInt(static_cast<int32_t>(bitmap.size()));
    out->writeBytes(reinterpret_cast<const uint8_t*>(bitmap.data()),
                    static_cast<int32_t>(bitmap.size()));
    out->writeVInt(static_cast<int32_t>(norms.size()));
    if (!norms.empty()) {
        out->writeBytes(norms.data(), static_cast<int32_t>(norms.size()));
    }
}

int64_t SparseNorms::readHeader(IndexInput* in) {
    uint8_t header[HEADER_LENGTH];
    in->readBytes(header, HEADER_LENGTH);
    if (memcmp(header, HEADER, HEADER_LENGTH) != 0) {
        _CLTHROWA(CL_ERR_CorruptIndex, "sparse norms: unknown header or version");
    }
    return in->getFilePointer();
}

void SparseNorms::readEntry(IndexInput* in, int64_t entryPosition, int64_t* totalTermCount,
                            int64_t* normsPosition, int64_t* nextEntryPosition) {
    in->seek(entryPosition);
    *totalTermCount = in->readLong();
    *normsPosition = in->getFilePointer();
    const int32_t bitmapSize = in->readVInt();
    // lands on the norm count, which follows the bitmap
    in->seek(in->getFilePointer() + bitmapSize);
    const int32_t count = in->readVInt();
    *nextEntryPosition = in->getFilePointer() + count;
}

void SparseNorms::readNorms(IndexInput* in, int32_t maxDoc, uint8_t* bytes) {
    const int32_t bitmapSize = in->readVInt();
    std::vector<char> buffer(bitmapSize);
    in->readBytes(reinterpret_cast<uint8_t*>(buffer.data()), bitmapSize);
    roaring::Roaring docs;
    try {
        docs = roaring::Roaring::readSafe(buffer.data(), buffer.size());
    } catch (const std::exception& e) {
        _CLTHROWA(CL_ERR_CorruptIndex,
                  (std::string("sparse norms: bad document bitmap: ") + e.what()).c_str());
    }
    const int32_t count = in->readVInt();
    if (static_cast<uint64_t>(count) != docs.cardinality() ||
        (count > 0 && docs.maximum() >= static_cast<uint32_t>(maxDoc))) {
        _CLTHROWA(CL_ERR_CorruptIndex, "sparse norms: bitmap does not match the norms");
    }
    std::vector<uint8_t> norms(count);
    if (count > 0) {
        in->readBytes(norms.data(), count);
    }

    memset(bytes, defaultNorm(), maxDoc);
    size_t i = 0;
    for (const uint32_t doc : docs) {
        bytes[doc] = norms[i++];
    }
}

CL_NS_END

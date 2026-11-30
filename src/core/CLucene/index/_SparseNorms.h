#pragma once

#include <cstdint>
#include <roaring/roaring.hh>
#include <vector>

#include "CLucene/_ApiHeader.h"
#include "CLucene/store/IndexInput.h"
#include "CLucene/store/IndexOutput.h"

CL_NS_DEF(index)

// The sparse norms file (.nrs) of a segment. A dense .nrm file stores one norm byte for every
// document of the segment; this file stores the norm only for the documents that hold the
// field, so a field that most documents lack costs bytes in proportion to its values.
//
// Layout: the 4-byte header, then one entry for every field with sparse norms, in field
// number order:
//   int64  the field's total term count
//   vint   the size of a portable roaring bitmap, then the bitmap: the documents with a norm
//   vint   the number of norms, which is the cardinality of the bitmap, then the norm bytes
//          in document order
//
// A document outside the bitmap reads the default norm, the byte a dense .nrm file stores for
// a document without the field. For example, norms {doc 1: 3, doc 4: 7} in a 6-document
// segment decode to [1, 3, 1, 1, 7, 1], the same bytes the dense file holds.
class SparseNorms {
public:
    static const char* EXTENSION;

    // The norm of a document that does not hold the field.
    static uint8_t defaultNorm();

    static void writeHeader(CL_NS(store)::IndexOutput* out);
    // Writes one field. runOptimize() is applied to `docs` before it is serialized.
    static void writeField(CL_NS(store)::IndexOutput* out, int64_t totalTermCount,
                           roaring::Roaring& docs, const std::vector<uint8_t>& norms);

    // Checks the header at the current position. Returns the position of the first entry.
    static int64_t readHeader(CL_NS(store)::IndexInput* in);
    // Reads the entry at `entryPosition`: the field's total term count, the position readNorms()
    // starts from, and the position of the next entry. It never seeks to the end of the file,
    // which a file input may refuse, as the next position of the last entry is.
    static void readEntry(CL_NS(store)::IndexInput* in, int64_t entryPosition,
                          int64_t* totalTermCount, int64_t* normsPosition,
                          int64_t* nextEntryPosition);
    // Decodes the field's norms at the current position into `maxDoc` bytes.
    static void readNorms(CL_NS(store)::IndexInput* in, int32_t maxDoc, uint8_t* bytes);
};

CL_NS_END

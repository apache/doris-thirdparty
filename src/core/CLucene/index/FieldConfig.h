#pragma once

#include <cstdint>

enum class FlagBits : uint32_t {
    DICT_COMPRESS = 1 << 0, // 00000000 00000000 00000000 00000001
    // Norms are kept only for the documents that hold the field, in a .nrs file. The field
    // is persisted with OMIT_NORMS set, so a reader that does not know this flag sees a
    // field without norms instead of misreading the .nrs layout as dense .nrm norms.
    // Only persisted by IndexVersion::kV3 and later, which store the flags.
    SPARSE_NORMS = 1 << 1, // 00000000 00000000 00000000 00000010
};

static inline bool isFlagSet(uint32_t flags, FlagBits flag) {
    return flags & static_cast<uint32_t>(flag);
}
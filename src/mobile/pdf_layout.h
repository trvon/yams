#pragma once

// PDF text and word geometry for the mobile bindings, backed by zpdf.
// Built with zpdf only when YAMS_MOBILE_HAVE_ZPDF is defined; otherwise every
// call reports that PDF support is unavailable.

#include <cstddef>
#include <string>

#include <yams/core/types.h>

namespace yams::mobile::pdf {

/// True when this build links zpdf.
bool available() noexcept;

/// Page geometry and words for one 0-based page of the PDF at `path`, as JSON:
///   {"pageCount":N,"page":P,"mediaBox":[x0,y0,x1,y1],"cropBox":[...],
///    "rotation":0|90|180|270,"words":[[x0,y0,x1,y1,emSize,"text"],...]}
/// Boxes are PDF user space (y up). The visible page is the crop box turned
/// clockwise by `rotation`. The last opened file stays open for the next call.
Result<std::string> layoutJson(const std::string& path, int page);

/// Plain text of every page, pages separated by a form feed, for full-text
/// indexing. Stops after `maxBytes` of text.
Result<std::string> extractText(const std::string& bytes, std::size_t maxBytes);

/// Closes the cached document, if any.
void closeCached() noexcept;

} // namespace yams::mobile::pdf

#pragma once
#if __has_include("ute/txrx/contracts/txrx_interfaces.h")
#include <memory>
#include "ute/txrx/contracts/txrx_interfaces.h"

namespace ock::ute::ordering {
// One instance per engine. Pass the engine's maxFragGroups; each peer
// must agree on the initial business SN (0..0xFFFFFE). 0xFFFFFF is control.
std::unique_ptr<txrx::IReorderWindow> MakeTxRxReorder(uint32_t maxFragGroups = 4, uint32_t firstSn = 1);
} // namespace ock::ute::ordering
#endif

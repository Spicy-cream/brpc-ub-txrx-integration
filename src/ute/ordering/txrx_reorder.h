/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * ubs-comm is licensed under the Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 * http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND, EITHER EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT, MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once
#if __has_include("ute/txrx/contracts/txrx_interfaces.h")
#include <memory>
#include "ute/txrx/contracts/txrx_interfaces.h"

namespace ock::ute::ordering {
// One instance per engine. Pass the engine's maxFragGroups; each peer
// must agree on the initial wire SN in [0, 0xFFFFFE] (0xFFFFFF is reserved
// for V1 CONTROL_SN). The PR #8 fixture starts at 1.
std::unique_ptr<txrx::IReorderWindow> MakeTxRxReorder(uint32_t maxFragGroups = 4, uint32_t firstSn = 1);
} // namespace ock::ute::ordering
#endif

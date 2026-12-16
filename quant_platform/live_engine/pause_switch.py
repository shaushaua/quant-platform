# -*- coding: utf-8 -*-
"""新因子计算运行时总开关（文件开关, 不需重启 pod）。

盘中出现问题（如早盘异常）时, 在 pod 里 touch 一个文件即可立即停掉全部
"新因子"计算 —— minagg 分钟档 + minagg 收盘全天档 + eileen 影子推理;
老的 F_ 因子 / daily_position / csi2000 / 推单网关链路完全不受影响。
删除文件即恢复。被停掉的档位不回补（冻结时点契约, 与正常跳档同语义）。

    kubectl exec <pod> -- touch /data/quant/minagg/PAUSE_NEW_FACTOR    # 关
    kubectl exec <pod> -- rm -f  /data/quant/minagg/PAUSE_NEW_FACTOR   # 恢复

文件内容可写原因（第一行, ≤200 字）, 会带进日志与告警。
开关状态发生变化（开↔关）时每个接入方各发一条飞书 —— 收到几条告警就
代表几个子系统都已确认生效。
"""

from __future__ import annotations

import logging
import os
from typing import Tuple

logger = logging.getLogger(__name__)

_last_state = {}   # tag -> 上次是否暂停（None=尚未观测过, 不告警）


def pause_file_path() -> str:
    return os.environ.get("NEW_FACTOR_PAUSE_FILE", "/data/quant/minagg/PAUSE_NEW_FACTOR")


def new_factor_paused(tag: str) -> Tuple[bool, str]:
    """返回 (是否暂停, 原因文本)。tag=调用方标识（minagg/minagg_daily/eileen_shadow）。

    每 tick 调一次（一次 os.path.exists, 微秒级）; 状态变化时才打日志+飞书,
    便于在中午收盘应急操作后立刻从飞书确认开关已生效。
    """
    path = pause_file_path()
    paused = os.path.exists(path)
    reason = ""
    if paused:
        try:
            with open(path, encoding="utf-8", errors="ignore") as f:
                reason = f.read(200).strip().replace("\n", " ")
        except OSError:
            reason = ""
    prev = _last_state.get(tag)
    if prev is not None and prev != paused:
        if paused:
            msg = f"新因子计算已暂停: {reason or path}（老链路不受影响; 删除该文件恢复）"
        else:
            msg = "新因子计算已恢复（暂停文件已删除; 恢复后的下一档起继续, 停掉的档不回补）"
        logger.warning("[%s] %s", tag, msg)
        try:
            from ..utils.notify import feishu_alert
            feishu_alert(f"[{tag}] 新因子总开关", msg)
        except Exception:
            logger.debug("[%s] feishu alert failed", tag, exc_info=True)
    _last_state[tag] = paused
    return paused, reason

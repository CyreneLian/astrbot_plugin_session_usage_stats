"""
Quart/Web API 路由处理器
"""
import sqlite3
from datetime import datetime, timedelta
from typing import Any, Dict, List, Tuple
from quart import jsonify, request as qreq
from astrbot.api import logger

class ApiHandler:
    """Quart/Web API 路由处理器"""
    def __init__(self, plugin: Any):
        self.plugin = plugin

    def register_apis(self):
        """注册 API 路由"""
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/stats",
            self._api_stats,
            ["GET"],
            "模型用量数据查询"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/trend",
            self._api_trend,
            ["GET"],
            "模型用量趋势查询"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/model_stats",
            self._api_model_stats,
            ["GET"],
            "模型用量占比与模型统计查询"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/clear",
            self._api_clear,
            ["POST"],
            "清空模型用量数据"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/notice_status",
            self._api_notice_status,
            ["GET"],
            "升级提示已读状态查询"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/notice_ack",
            self._api_notice_ack,
            ["POST"],
            "升级提示确认已读"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/limits",
            self._api_limits,
            ["GET"],
            "用量限制与告警详细设置查询"
        )
        self.plugin.context.register_web_api(
            "/astrbot_plugin_session_usage_stats/page/limits_save",
            self._api_limits_save,
            ["POST"],
            "保存单会话用量限制与告警设置"
        )

    async def _api_stats(self):
        bucket_type = qreq.args.get("bucket_type", "day")
        if bucket_type not in ("day", "week", "month", "year", "all"):
            bucket_type = "day"
        try:
            await self.plugin._scan_before_query()
            # 数据库查询放到线程池，防止 I/O 阻塞
            data, window_label, start, end = await self.plugin.db.run_async(
                self.plugin._query_rolling_usage, bucket_type
            )
            return jsonify({
                "ok": True,
                "bucket_type": bucket_type,
                "bucket_key": window_label,
                "window_label": window_label,
                "start_at": start.isoformat(timespec="seconds"),
                "end_at": end.isoformat(timespec="seconds"),
                "rows": data,
            })
        except Exception as e:
            return jsonify(self.plugin._empty_api_window_payload(bucket_type, "stats", e))

    async def _api_trend(self):
        bucket_type = qreq.args.get("bucket_type", "day")
        if bucket_type not in ("day", "week", "month", "year", "all"):
            bucket_type = "day"
        try:
            await self.plugin._scan_before_query()

            start, end, window_label, cst = self.plugin._rolling_window(bucket_type)
            if bucket_type == "day":
                granularity = "hour"
                step = timedelta(hours=1)
                count = 24
                labels = [(start + step * i).strftime("%m-%d %H:00") for i in range(count)]
                def key_of(dt):
                    idx = int((dt - start).total_seconds() // 3600)
                    return labels[idx] if 0 <= idx < count else None
            elif bucket_type == "week":
                granularity = "day"
                step = timedelta(days=1)
                count = 7
                labels = [(start + step * i).strftime("%Y-%m-%d") for i in range(count)]
                def key_of(dt):
                    idx = int((dt - start).total_seconds() // 86400)
                    return labels[idx] if 0 <= idx < count else None
            elif bucket_type == "year":
                granularity = "month"
                count = 12
                # 最近12个月
                labels = []
                cur = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                for _ in range(12):
                    labels.append(cur.strftime("%Y-%m"))
                    # 增加一个月
                    year = cur.year + (cur.month // 12)
                    month = (cur.month % 12) + 1
                    cur = cur.replace(year=year, month=month)
                def key_of(dt):
                    m_str = dt.strftime("%Y-%m")
                    return m_str if m_str in labels else None
            elif bucket_type == "all":
                granularity = "month"
                labels = []
                # 从第一笔记录到现在按月生成标签
                cur = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                while cur <= end:
                    labels.append(cur.strftime("%Y-%m"))
                    year = cur.year + (cur.month // 12)
                    month = (cur.month % 12) + 1
                    cur = cur.replace(year=year, month=month)
                def key_of(dt):
                    m_str = dt.strftime("%Y-%m")
                    return m_str if m_str in labels else None
            else:
                granularity = "day"
                step = timedelta(days=1)
                count = 30
                labels = [(start + step * i).strftime("%Y-%m-%d") for i in range(count)]
                def key_of(dt):
                    idx = int((dt - start).total_seconds() // 86400)
                    return labels[idx] if 0 <= idx < count else None

            empty = {
                k: {
                    "bucket_key": k,
                    "round_count": 0,
                    "user_message_count": 0,
                    "bot_message_count": 0,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "total_tokens": 0,
                    "session_count": 0,
                }
                for k in labels
            }
            sessions_by_key: dict[str, set[str]] = {k: set() for k in labels}

            # 线程池中异步查询
            # 智能选择桶类型：24h/7d 用 hour 桶，30天及以上用 day 桶
            if bucket_type in ("day", "week"):
                trend_keys = self.plugin._rolling_hour_bucket_keys(start, end, cst)
            else:
                trend_keys = []
                cur_day = start.astimezone(cst).replace(hour=0, minute=0, second=0, microsecond=0)
                end_day = end.astimezone(cst).replace(hour=0, minute=0, second=0, microsecond=0)
                while cur_day <= end_day:
                    trend_keys.append(cur_day.strftime("%Y-%m-%d"))
                    cur_day += timedelta(days=1)

            trend_rows = await self.plugin.db.run_async(
                self.plugin._query_stored_rows_for_trend, trend_keys, bucket_type
            )
            filled_keys: set[tuple[str, str, str]] = set()

            for row in trend_rows:
                try:
                    bk = row["bucket_key"]
                    if " " in bk:
                        row_dt = datetime.strptime(bk, "%Y-%m-%d %H").replace(tzinfo=cst)
                    else:
                        row_dt = datetime.strptime(bk, "%Y-%m-%d").replace(tzinfo=cst)
                except Exception:
                    continue
                key = key_of(row_dt)
                if key not in empty:
                    continue
                item = empty[key]
                item["round_count"] += int(row["round_count"] or 0)
                item["user_message_count"] += int(row["user_message_count"] or 0)
                item["bot_message_count"] += int(row["bot_message_count"] or 0)
                item["input_tokens"] += int(row["input_tokens"] or 0)
                item["output_tokens"] += int(row["output_tokens"] or 0)
                item["total_tokens"] += int(row["total_tokens"] or 0)
                sessions_by_key[key].add(f"{row['platform_id']}:{row['session_id']}")
                filled_keys.add((str(row["platform_id"]), str(row["session_id"]), row["bucket_key"]))



            data = []
            for key in labels:
                item = empty[key]
                item["session_count"] = len(sessions_by_key[key])
                data.append(item)
            return jsonify({
                "ok": True,
                "bucket_type": bucket_type,
                "bucket_key": window_label,
                "window_label": window_label,
                "granularity": granularity,
                "start_at": start.isoformat(timespec="seconds"),
                "end_at": end.isoformat(timespec="seconds"),
                "rows": data,
            })
        except Exception as e:
            payload = self.plugin._empty_api_window_payload(bucket_type, "trend", e)
            payload["granularity"] = "hour" if bucket_type == "day" else "day"
            return jsonify(payload)

    async def _api_model_stats(self):
        bucket_type = qreq.args.get("bucket_type", "day")
        scope = qreq.args.get("scope", "chat")
        if bucket_type not in ("day", "week", "month", "year", "all"):
            bucket_type = "day"
        if scope not in ("chat", "all"):
            scope = "chat"
        try:
            try:
                self.plugin._wrap_model_call_providers()
            except Exception as e:
                logger.debug(f"[session_usage_stats] 查询模型统计前补包 Provider 失败: {e}", exc_info=True)
            if scope == "all":
                await self.plugin._flush_model_call_buffer()
            
            rows, window_label, start, end = await self.plugin.db.run_async(
                self.plugin._query_model_usage, bucket_type, scope
            )
            return jsonify({
                "ok": True,
                "bucket_type": bucket_type,
                "bucket_key": window_label,
                "window_label": window_label,
                "start_at": start.isoformat(timespec="seconds"),
                "end_at": end.isoformat(timespec="seconds"),
                "scope": scope,
                "rows": rows,
            })
        except Exception as e:
            return jsonify(self.plugin._empty_api_window_payload(bucket_type, "model_stats", e))

    async def _api_notice_status(self):
        """返回升级提示是否已被确认（供前端决定是否弹窗）"""
        seen = await self.plugin.db.run_async(self.plugin.db.is_notice_seen)
        return {"seen": bool(seen)}

    async def _api_notice_ack(self):
        """标记升级提示为已确认"""
        await self.plugin.db.run_async(self.plugin.db.set_notice_seen)
        return {"ok": True}

    async def _api_clear(self):
        """物理清空插件数据库三张统计表 + VACUUM 瘦身（真正的清空）。"""
        try:
            # ① 物理清空三张统计表（DELETE 全部数据）
            def clear_all():
                conn = sqlite3.connect(self.plugin.db_path, timeout=10)
                try:
                    conn.execute("DELETE FROM usage_stats")
                    conn.execute("DELETE FROM model_usage_stats")
                    conn.execute("DELETE FROM model_call_stats")
                    conn.commit()
                finally:
                    conn.close()
            await self.plugin.db.run_async(clear_all)

            # ② 更新扫描游标与同步游标到主库最新，防止 scanner/同步补扫旧数据重建
            last_message_id = self.plugin._get_main_history_max_id()
            self.plugin.db.set_last_message_id(last_message_id)
            try:
                main_db_path = self.plugin._resolve_main_db_path()
                if main_db_path:
                    mconn = sqlite3.connect(str(main_db_path), timeout=5)
                    try:
                        ps_max = mconn.execute("SELECT COALESCE(MAX(id),0) FROM provider_stats").fetchone()[0] or 0
                    finally:
                        mconn.close()
                    self.plugin.db.set_provider_stats_cursor(int(ps_max))
            except Exception as e:
                logger.warning(f"[session_usage_stats] 更新同步游标失败: {e}", exc_info=True)

            # ③ 设置 clear_at（防御：滚动窗口从当前开始，防止残留回流）
            try:
                from zoneinfo import ZoneInfo
                cst = ZoneInfo("Asia/Shanghai")
                clear_at_iso = datetime.now(cst).isoformat(timespec="seconds")
                self.plugin.db.set_clear_at(clear_at_iso, last_message_id)
            except Exception as e:
                logger.warning(f"[session_usage_stats] 设置清空标记失败: {e}", exc_info=True)

            # ④ VACUUM 瘦身（物理删除后才有意义）
            def run_vacuum():
                conn = sqlite3.connect(self.plugin.db_path, timeout=10)
                try:
                    conn.execute("VACUUM")
                    return 1
                finally:
                    conn.close()
            vacuumed = await self.plugin.db.run_async(run_vacuum)

            return jsonify({"ok": True, "deleted_usage": 0, "deleted_model_usage": 0, "deleted_model_call": 0, "vacuumed": vacuumed})
        except Exception as e:
            return jsonify(self.plugin._api_error_payload("clear", e, last_message_id=None))

    async def _api_limits(self):
        """用量限制与告警详细面板：今日活跃会话 + 每会话自定义配置 + 插件默认值与生效值"""
        try:
            from zoneinfo import ZoneInfo
            cst = ZoneInfo("Asia/Shanghai")
            today = datetime.now(cst).strftime("%Y-%m-%d")

            def _query():
                conn = sqlite3.connect(self.plugin.db_path, timeout=10)
                try:
                    return conn.execute(
                        "SELECT platform_id, session_id, total_tokens, round_count FROM usage_stats "
                        "WHERE bucket_type='day' AND bucket_key=? "
                        "ORDER BY (total_tokens + round_count * 1000) DESC",
                        (today,),
                    ).fetchall()
                finally:
                    conn.close()

            rows = await self.plugin.db.run_async(_query)
            overrides = await self.plugin.db.run_async(self.plugin.db.list_session_limits)

            pc = self.plugin.plugin_config
            alert_daily_default = pc.alert_daily_threshold
            alert_session_default = pc.alert_session_threshold
            defaults = {
                "limit_enabled": pc.limit_enabled,
                "limit_mode": pc.limit_mode,
                "limit_session_default": pc.limit_session_default,
                "limit_global_default": pc.limit_global_default,
                "alert_enabled": pc.alert_enabled,
                "alert_mode": pc.alert_mode,
                "alert_daily_default": alert_daily_default,
                "alert_session_default": alert_session_default,
            }

            sessions = []
            for r in rows:
                pid, sid = str(r[0]), str(r[1])
                custom = overrides.get((pid, sid))
                eff = {
                    "limit_on": custom["limit_enabled"] if custom and custom.get("limit_enabled") is not None
                                else (1 if pc.limit_enabled else 0),
                    "limit_value": custom["limit_value"] if custom and custom.get("limit_value") is not None
                                   else pc.limit_session_default,
                    "alert_on": custom["alert_enabled"] if custom and custom.get("alert_enabled") is not None
                                else (1 if pc.alert_enabled else 0),
                    "alert_value": custom["alert_value"] if custom and custom.get("alert_value") is not None
                                   else alert_session_default,
                }
                sessions.append({
                    "platform_id": pid,
                    "session_id": sid,
                    "today_tokens": int(r[2] or 0),
                    "today_rounds": int(r[3] or 0),
                    "custom": custom,
                    "effective": eff,
                })
            return jsonify({"ok": True, "today": today, "defaults": defaults, "sessions": sessions})
        except Exception as e:
            return jsonify(self.plugin._api_error_payload("limits", e))

    async def _api_limits_save(self):
        """保存单会话的用量限制/告警设置。字段传 null 表示该项跟随插件默认值；四项全 null 时恢复默认（删除自定义）。"""
        try:
            body = await qreq.get_json(force=True, silent=True) or {}
            pid = str(body.get("platform_id", "")).strip()
            sid = str(body.get("session_id", "")).strip()
            if not pid or not sid:
                return jsonify({"ok": False, "error": "platform_id / session_id 不能为空"})

            def _norm_switch(v):
                if v is None:
                    return None
                return 1 if bool(v) else 0

            def _norm_value(v):
                if v is None or (isinstance(v, str) and not v.strip()):
                    return None
                try:
                    n = int(v)
                except (TypeError, ValueError):
                    return None
                return n if n >= 0 else None

            le = _norm_switch(body.get("limit_enabled"))
            lv = _norm_value(body.get("limit_value"))
            ae = _norm_switch(body.get("alert_enabled"))
            av = _norm_value(body.get("alert_value"))
            await self.plugin.db.run_async(
                self.plugin.db.upsert_session_limit, pid, sid, le, lv, ae, av
            )
            return jsonify({"ok": True})
        except Exception as e:
            return jsonify(self.plugin._api_error_payload("limits_save", e))

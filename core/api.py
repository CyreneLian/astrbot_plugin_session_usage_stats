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
            spec = self.plugin._window_spec(bucket_type)
            labels = spec["labels"]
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
            trend_keys = spec["keys"]
            key_to_label = spec["key_to_label"]

            trend_rows = await self.plugin.db.run_async(
                self.plugin._query_stored_rows_for_trend, trend_keys, bucket_type
            )
            for row in trend_rows:
                raw_key = str(row.get("bucket_key") or "")
                label = key_to_label.get(raw_key)
                if label is None or label not in empty:
                    continue
                item = empty[label]
                item["round_count"] += int(row.get("round_count") or 0)
                item["user_message_count"] += int(row.get("user_message_count") or 0)
                item["bot_message_count"] += int(row.get("bot_message_count") or 0)
                item["input_tokens"] += int(row.get("input_tokens") or 0)
                item["output_tokens"] += int(row.get("output_tokens") or 0)
                item["total_tokens"] += int(row.get("total_tokens") or 0)
                sessions_by_key[label].add(f"{row['platform_id']}:{row['session_id']}")

            data = []
            for key in labels:
                item = empty[key]
                item["session_count"] = len(sessions_by_key[key])
                data.append(item)
            return jsonify({
                "ok": True,
                "bucket_type": bucket_type,
                "bucket_key": spec["window_label"],
                "window_label": spec["window_label"],
                "granularity": spec["granularity"],
                "start_at": spec["start"].isoformat(timespec="seconds"),
                "end_at": spec["end"].isoformat(timespec="seconds"),
                "rows": data,
            })
        except Exception as e:
            payload = self.plugin._empty_api_window_payload(bucket_type, "trend", e)
            payload["granularity"] = "hour" if bucket_type == "day" else ("month" if bucket_type in ("year", "all") else "day")
            return jsonify(payload)

    async def _api_model_stats(self):
        bucket_type = qreq.args.get("bucket_type", "day")
        scope = qreq.args.get("scope", "chat")
        if bucket_type not in ("day", "week", "month", "year", "all"):
            bucket_type = "day"
        if scope not in ("chat", "all"):
            scope = "chat"
        try:
            await self.plugin._scan_before_query()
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
            # 0) 先落盘并丢弃包装器内存缓冲：避免清空后旧缓冲（清空前抓到的调用）又被 flush 回写
            try:
                await self.plugin._flush_model_call_buffer()
            except Exception as e:
                logger.warning(f"[session_usage_stats] 清空前 flush 模型调用缓冲失败: {e}", exc_info=True)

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

            # 清空执行期间可能新入队的旧调用也一并丢弃（清空完成后的新调用会重新入 buffer）
            try:
                async with self.plugin._model_call_lock:
                    self.plugin._model_call_buffer.clear()
            except Exception:
                pass

            # ② 更新扫描游标与同步游标到主库最新，防止 scanner/同步补扫旧数据重建
            last_message_id = self.plugin._get_main_history_max_id()
            self.plugin.db.set_last_message_id(last_message_id)
            try:
                main_db_path = self.plugin._resolve_main_db_path()
                if main_db_path:
                    mconn = sqlite3.connect(str(main_db_path), timeout=5)
                    try:
                        existing_main_tables = {
                            str(r[0])
                            for r in mconn.execute(
                                "SELECT name FROM sqlite_master WHERE type='table'"
                            ).fetchall()
                        }
                        for table, cursor_key in (
                            ("provider_stats", "provider_stats_cursor"),
                            ("chat_request_stats", "chat_request_stats_cursor"),
                        ):
                            if table not in existing_main_tables:
                                continue
                            mx = mconn.execute(f"SELECT COALESCE(MAX(id),0) FROM {table}").fetchone()[0] or 0
                            self.plugin.db.set_sync_cursor(cursor_key, int(mx))
                    finally:
                        mconn.close()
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

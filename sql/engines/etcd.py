# -*- coding: UTF-8 -*-
"""
@author: zhang
@file: etcd.py
@time: 2026/05/16
etcd engine - 支持etcd key-value的增删改查
"""

import logging
import os
import traceback

# etcd3 依赖 protobuf，新版 protobuf 需要此环境变量避免兼容性问题
os.environ.setdefault("PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION", "python")

import etcd3

from . import EngineBase
from .models import ResultSet, ReviewSet, ReviewResult

logger = logging.getLogger("default")


class EtcDEngine(EngineBase):
    def get_connection(self, db_name=None):
        """获取etcd连接"""
        try:
            conn = etcd3.client(
                host=self.host,
                port=self.port,
                user=self.user or None,
                password=self.password or None,
                timeout=10,
            )
            return conn
        except Exception as e:
            logger.error(f"etcd连接失败: {str(e)}")
            raise Exception(f"etcd连接失败: {str(e)}")

    name = "etcd"
    info = "etcd engine"
    test_query = "get /"

    def test_connection(self):
        """测试连接"""
        result = ResultSet(full_sql=self.test_query)
        try:
            conn = self.get_connection()
            status = conn.status()
            result.rows = [[f"连接成功, 版本: {status.version}"]]
            result.column_list = ["状态"]
        except Exception as e:
            result.error = f"连接失败: {str(e)}"
            result.rows = []
        return result

    def get_all_databases(self, **kwargs):
        """获取所有'数据库' - etcd没有数据库概念, 返回根路径标识"""
        result = ResultSet(full_sql="")
        result.rows = [["/"]]
        result.column_list = ["路径"]
        return result

    def get_all_tables(self, db_name, **kwargs):
        """获取所有'表' - 返回指定前缀下的第一层key"""
        result = ResultSet(full_sql="")
        table_info_list = []
        try:
            conn = self.get_connection()
            prefix = db_name if db_name and db_name != "/" else ""
            # 获取前缀下的所有key, 提取第一层路径作为"表"
            seen_prefixes = set()
            for value, meta in conn.get_prefix(prefix if prefix else "/"):
                key = meta.key.decode("utf-8") if isinstance(meta.key, bytes) else meta.key
                # 取第一层路径
                parts = key.strip("/").split("/")
                if parts and parts[0]:
                    top = "/" + parts[0]
                    if top not in seen_prefixes:
                        seen_prefixes.add(top)
                        table_info_list.append(top)
            # 限制返回数量
            table_info_list = table_info_list[:100]
        except Exception as e:
            logger.error(f"get_all_tables执行报错: {e}")
            result.error = str(e)
        result.rows = table_info_list
        return result

    def query_check(self, db_name=None, sql="", limit_num=0):
        """查询语句的检查"""
        result = {
            "msg": "",
            "bad_query": True,
            "filtered_sql": sql,
            "has_star": False,
        }
        safe_cmd = [
            "get",
            "get_prefix",
            "get_all",
        ]
        sql_stripped = sql.strip().lower()
        for cmd in safe_cmd:
            if sql_stripped.startswith(cmd):
                result["bad_query"] = False
                break
        if result["bad_query"]:
            result["msg"] = "仅支持查询命令: get, get_prefix, get_all"
        return result

    def filter_sql(self, sql="", limit_num=0):
        return sql.strip()

    def query_masking(self, db_name=None, sql="", resultset=None):
        """不做脱敏"""
        return resultset

    def query(self, db_name=None, sql="", limit_num=0, close_conn=True, **kwargs):
        """执行etcd查询"""
        result_set = ResultSet(full_sql=sql)
        sql_stripped = sql.strip()
        sql_lower = sql_stripped.lower()

        try:
            conn = self.get_connection()

            if sql_lower.startswith("get "):
                result_set = self._handle_get(conn, sql_stripped)
            elif sql_lower.startswith("get_prefix "):
                result_set = self._handle_get_prefix(conn, sql_stripped, limit_num)
            elif sql_lower == "get_all":
                result_set = self._handle_get_all(conn, limit_num)
            else:
                result_set.error = f"不支持的查询命令: {sql_stripped.split()[0]}"

        except Exception as e:
            logger.warning(f"etcd查询执行报错, 语句: {sql}, 错误: {traceback.format_exc()}")
            result_set.error = str(e)

        if limit_num > 0 and result_set.rows:
            result_set.rows = result_set.rows[0:limit_num]

        return result_set

    def _handle_get(self, conn, sql):
        """处理 get <key>"""
        result_set = ResultSet(full_sql=sql)
        key = sql[4:].strip()
        if not key:
            result_set.error = "get命令需要指定key"
            return result_set

        value, meta = conn.get(key)
        result_set.column_list = ["Key", "Value"]
        if value is not None:
            val_str = value.decode("utf-8") if isinstance(value, bytes) else str(value)
            result_set.rows = [(key, val_str)]
        else:
            result_set.rows = [(key, "(nil)")]
        result_set.affected_rows = len(result_set.rows)
        return result_set

    def _handle_get_prefix(self, conn, sql, limit_num=0):
        """处理 get_prefix <prefix>"""
        result_set = ResultSet(full_sql=sql)
        prefix = sql[11:].strip()
        if not prefix:
            result_set.error = "get_prefix命令需要指定前缀"
            return result_set

        result_set.column_list = ["Key", "Value"]
        rows = []
        for value, meta in conn.get_prefix(prefix):
            key = meta.key.decode("utf-8") if isinstance(meta.key, bytes) else meta.key
            val_str = value.decode("utf-8") if isinstance(value, bytes) else str(value)
            rows.append((key, val_str))
            if limit_num > 0 and len(rows) >= limit_num:
                break
        # 默认最多返回500条
        if limit_num == 0:
            rows = rows[:500]
        result_set.rows = rows
        result_set.affected_rows = len(rows)
        return result_set

    def _handle_get_all(self, conn, limit_num=0):
        """处理 get_all"""
        result_set = ResultSet(full_sql="get_all")
        result_set.column_list = ["Key", "Value"]
        rows = []
        for value, meta in conn.get_prefix("/"):
            key = meta.key.decode("utf-8") if isinstance(meta.key, bytes) else meta.key
            val_str = value.decode("utf-8") if isinstance(value, bytes) else str(value)
            rows.append((key, val_str))
            if limit_num > 0 and len(rows) >= limit_num:
                break
        if limit_num == 0:
            rows = rows[:500]
        result_set.rows = rows
        result_set.affected_rows = len(rows)
        return result_set

    def execute_check(self, db_name=None, sql=""):
        """执行语句的检查, 返回ReviewSet"""
        check_result = ReviewSet(full_sql=sql)
        split_sql = [cmd.strip() for cmd in sql.split("\n") if cmd.strip()]
        line = 1
        for cmd in split_sql:
            cmd_lower = cmd.strip().lower()
            if cmd_lower.startswith("put ") or cmd_lower.startswith("delete") or cmd_lower.startswith("delete_prefix "):
                check_result.rows.append(
                    ReviewResult(
                        id=line,
                        errlevel=0,
                        stagestatus="Audit completed",
                        errormessage="审核通过",
                        sql=cmd,
                        affected_rows=0,
                        execute_time=0,
                    )
                )
            else:
                check_result.rows.append(
                    ReviewResult(
                        id=line,
                        errlevel=2,
                        stagestatus="Audit completed",
                        errormessage=f"不支持的写入命令: {cmd.split()[0] if cmd.split() else cmd}",
                        sql=cmd,
                        affected_rows=0,
                        execute_time=0,
                    )
                )
                check_result.error_count += 1
            line += 1
        return check_result

    def execute_workflow(self, workflow):
        """执行上线单"""
        sql = workflow.sqlworkflowcontent.sql_content
        split_sql = [cmd.strip() for cmd in sql.split("\n") if cmd.strip()]
        execute_result = ReviewSet(full_sql=sql)
        line = 1
        cmd = None
        try:
            conn = self.get_connection(db_name=workflow.db_name)
            from common.utils.timer import FuncTimer

            for cmd in split_sql:
                cmd_lower = cmd.strip().lower()
                with FuncTimer() as t:
                    if cmd_lower.startswith("put "):
                        self._exec_put(conn, cmd)
                    elif cmd_lower.startswith("delete_prefix "):
                        self._exec_delete_prefix(conn, cmd)
                    elif cmd_lower.startswith("delete "):
                        self._exec_delete(conn, cmd)
                    else:
                        raise Exception(f"不支持的命令: {cmd}")

                execute_result.rows.append(
                    ReviewResult(
                        id=line,
                        errlevel=0,
                        stagestatus="Execute Successfully",
                        errormessage="执行成功",
                        sql=cmd,
                        affected_rows=1,
                        execute_time=t.cost,
                    )
                )
                line += 1
        except Exception as e:
            logger.warning(f"etcd命令执行报错, 语句: {cmd or sql}, 错误: {traceback.format_exc()}")
            execute_result.error = str(e)
            execute_result.rows.append(
                ReviewResult(
                    id=line,
                    errlevel=2,
                    stagestatus="Execute Failed",
                    errormessage=f"异常信息: {e}",
                    sql=cmd,
                    affected_rows=0,
                    execute_time=0,
                )
            )
            line += 1
            for statement in split_sql[line - 1 :]:
                execute_result.rows.append(
                    ReviewResult(
                        id=line,
                        errlevel=0,
                        stagestatus="Audit completed",
                        errormessage="前序语句失败, 未执行",
                        sql=statement,
                        affected_rows=0,
                        execute_time=0,
                    )
                )
                line += 1
        return execute_result

    def _exec_put(self, conn, sql):
        """执行 put <key> <value>"""
        parts = sql.strip()[4:].strip()
        sep = parts.find(" ")
        if sep == -1:
            raise Exception("put命令格式: put <key> <value>")
        key = parts[:sep].strip()
        value = parts[sep + 1 :].strip()
        conn.put(key, value)

    def _exec_delete(self, conn, sql):
        """执行 delete <key>"""
        key = sql.strip()[7:].strip()
        if not key:
            raise Exception("delete命令格式: delete <key>")
        deleted = conn.delete(key)
        if not deleted:
            raise Exception(f"key不存在: {key}")

    def _exec_delete_prefix(self, conn, sql):
        """执行 delete_prefix <prefix>"""
        prefix = sql.strip()[14:].strip()
        if not prefix:
            raise Exception("delete_prefix命令格式: delete_prefix <prefix>")
        response = conn.delete_prefix(prefix)
        return response.deleted

    @property
    def server_version(self):
        """返回etcd版本"""
        try:
            conn = self.get_connection()
            status = conn.status()
            version = status.version
            parts = version.split(".")
            return tuple(int(p) if p.isdigit() else 0 for p in parts[:3])
        except Exception as e:
            logger.error(f"获取etcd版本失败: {e}")
            return tuple()

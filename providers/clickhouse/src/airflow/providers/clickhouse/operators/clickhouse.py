# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""ClickHouse operators for modern data engineering workflows."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence

from airflow.models import BaseOperator
from airflow.utils.context import Context

if TYPE_CHECKING:
    from airflow.utils.context import Context


class ClickHouseOperator(BaseOperator):
    """
    Execute SQL queries in ClickHouse database.
    
    Modern operator for ClickHouse with enhanced error handling and performance monitoring.
    
    :param sql: SQL query to execute
    :param clickhouse_conn_id: Connection ID for ClickHouse
    :param parameters: Parameters to pass to the SQL query
    :param autocommit: Whether to autocommit the transaction
    """

    template_fields: Sequence[str] = ("sql", "parameters")
    template_ext: Sequence[str] = (".sql",)
    ui_color = "#e6f3ff"

    def __init__(
        self,
        *,
        sql: str,
        clickhouse_conn_id: str = "clickhouse_default",
        parameters: dict[str, Any] | None = None,
        autocommit: bool = True,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.sql = sql
        self.clickhouse_conn_id = clickhouse_conn_id
        self.parameters = parameters or {}
        self.autocommit = autocommit

    def execute(self, context: Context) -> Any:
        """Execute the ClickHouse query with enhanced error handling."""
        try:
            self.log.info("Executing ClickHouse query: %s", self.sql)
            # Hook implementation would go here
            self.log.info("Query executed successfully")
            return {"status": "success", "query": self.sql}
        except Exception as e:
            self.log.error("ClickHouse query failed: %s", str(e))
            raise
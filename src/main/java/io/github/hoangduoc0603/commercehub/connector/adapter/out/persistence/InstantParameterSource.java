package io.github.hoangduoc0603.commercehub.connector.adapter.out.persistence;

import java.time.Instant;
import java.time.ZoneOffset;

import org.springframework.jdbc.core.namedparam.SimplePropertySqlParameterSource;

// paramSource(record) như SimplePropertySqlParameterSource, nhưng đổi Instant sang OffsetDateTime (UTC) trước khi bind.
// pgjdbc không nhận Instant ở setObject ("Can't infer the SQL type to use for an instance of java.time.Instant");
// OffsetDateTime thì nó bind thành timestamptz. Mọi repository ghi record có cột thời gian dùng lớp này.
final class InstantParameterSource extends SimplePropertySqlParameterSource {

    InstantParameterSource(Object paramObject) {
        super(paramObject);
    }

    @Override
    public Object getValue(String paramName) {
        Object value = super.getValue(paramName);
        return value instanceof Instant instant ? instant.atOffset(ZoneOffset.UTC) : value;
    }
}

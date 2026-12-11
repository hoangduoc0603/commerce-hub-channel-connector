package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import java.util.UUID;

// UUIDv7 cho ID do connector tự sinh (eventId…), ADR-0009.
public interface IdGenerator {

    UUID next();
}

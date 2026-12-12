package io.github.hoangduoc0603.commercehub.connector.application.port.out;

import io.github.hoangduoc0603.commercehub.connector.domain.SyncCursor;

import java.util.Optional;
import java.util.UUID;

/**
 * @author duochv on 12/12/26 23:54
 */
public interface SyncCursorRepository {
    Optional<SyncCursor> find(UUID workspaceId, UUID shopId, String kind);
}

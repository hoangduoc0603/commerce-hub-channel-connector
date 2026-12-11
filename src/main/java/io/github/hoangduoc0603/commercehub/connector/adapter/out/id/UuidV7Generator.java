package io.github.hoangduoc0603.commercehub.connector.adapter.out.id;

import java.util.UUID;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.impl.TimeBasedEpochGenerator;
import io.github.hoangduoc0603.commercehub.connector.application.port.out.IdGenerator;
import org.springframework.stereotype.Component;

// Chép từ workspace (lý do chọn timeBasedEpochGenerator ghi ở đó).
@Component
class UuidV7Generator implements IdGenerator {

    private final TimeBasedEpochGenerator generator = Generators.timeBasedEpochGenerator();

    @Override
    public UUID next() {
        return generator.generate();
    }
}

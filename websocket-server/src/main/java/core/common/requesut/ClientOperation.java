package core.common.requesut;

import core.common.enums.ClientOperationType;
import lombok.Data;

import java.util.Set;

/**
 * @author jonathan.ji
 */
@Data
public class ClientOperation {
    private final ClientOperationType type;
    private final Set<String> params;
}

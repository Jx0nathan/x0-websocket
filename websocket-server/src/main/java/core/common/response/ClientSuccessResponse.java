package core.common.response;

import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author jonathan.ji
 */
@Data
@NoArgsConstructor
public class ClientSuccessResponse {
    private long id;
    private Object result;

    public ClientSuccessResponse(long id, Object result) {
        this.id = id;
        this.result = result;
    }
}

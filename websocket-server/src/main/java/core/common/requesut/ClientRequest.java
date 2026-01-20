package core.common.requesut;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * @author jonathan.ji
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ClientRequest {
    private String method;
    private List<Object> params;
    private long id;
    private Long e;
}

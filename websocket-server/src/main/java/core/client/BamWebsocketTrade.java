package core.client;

import lombok.Data;
import lombok.experimental.Accessors;

import java.util.Date;

@Data
@Accessors(chain = true)
public class BamWebsocketTrade {

    private String symbol;

    private Long tradeId;

    private Date bamTime;

}

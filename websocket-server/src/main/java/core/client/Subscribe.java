package core.client;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@NoArgsConstructor
@AllArgsConstructor
@Data
public class Subscribe {

    private String method;

    private String[] params;

    private int id;

    public Subscribe(String method, int id, String[] channelList) {
        this.method = method;
        this.id = id;
        this.params = channelList;
    }
}

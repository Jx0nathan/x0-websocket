package core.consumer;


import com.supercode.master.websocket.enums.PushMessageType;
import core.server.disruptor.EventDisruptor;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

@RestController
public class PushMessageController {

    @PostMapping("/push/test")
    public String pushMessage(@Validated @RequestBody PushVO pushVO) {
        EventDisruptor.pushMessage(pushVO.type, pushVO.target, pushVO.message.getBytes(StandardCharsets.UTF_8));
        return String.format("push message success, channel: %s, target: %s, message: %s", pushVO.type, pushVO.target, pushVO.message);
    }


    @Data
    public static class PushVO implements Serializable {
        private static final long serialVersionUID = 1L;

        //        @NotBlank(message = "channel can not be null")
        private PushMessageType type;

        @NotBlank(message = "target can not be null")
        private String target;

        @NotBlank(message = "message can not be null")
        private String message;
    }
}




package core.utils;


import com.supercode.framework.executor.AbstractThreadPoolBasicExecutor;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * @Author: Aaron Wu
 * @Date: 2023/3/29 16:41
 */
public class WebsocketExecutor extends AbstractThreadPoolBasicExecutor {

    private static final ThreadPoolExecutor THREAD_POOL_EXECUTOR = new WebsocketExecutor();

    private WebsocketExecutor() {
        super(8
                , 16
                , 60000L, TimeUnit.MILLISECONDS
                , new LinkedBlockingQueue<>(5000)
                , "websocket"
                , getDiscardPolicy()
        );
    }

    public static ThreadPoolExecutor getInstance() {
        return THREAD_POOL_EXECUTOR;
    }

}

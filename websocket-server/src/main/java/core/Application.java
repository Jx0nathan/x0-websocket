package core;

import com.supercode.infra.cache.EnableSupercodeCache;
import com.supercode.master.constant.HeaderConstant;
import com.supercode.master.utils.net.NetUtil;
import com.supercode.monitor.config.EnableCatClient;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;


/**
 * @author jonathan.ji
 */
@EnableSupercodeCache
@EnableCatClient
@SpringBootApplication
public class Application {

    public static void main(String[] args) {
        System.setProperty(HeaderConstant.LOCAL_IP, NetUtil.getLocalHost());
        SpringApplication.run(Application.class, args);
    }
}

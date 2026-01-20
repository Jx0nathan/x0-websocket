```shell
java -cp websocket-server-1.0.0-SNAPSHOT.jar \
-Dloader.main=core.cmd.ClientStarter org.springframework.boot.loader.PropertiesLauncher \
-c 10 \
-h 127.0.0.1 \
-p 8899 \
-P /ws/btcusdt@depth \
--heartBeatLoop 10
```
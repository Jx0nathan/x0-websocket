FROM maven:3.9.9-amazoncorretto-21 AS builder

WORKDIR /opt/app/
ARG ENVIRONMENT

COPY . .
COPY cicd/settings-${ENVIRONMENT}.xml /root/.m2/settings.xml
RUN mvn clean package -U -DskipTests

FROM amazoncorretto:21

ARG ENVIRONMENT

ARG APP_NAME=infra-websocket
ENV APP_NAME=${APP_NAME}

ARG APP_VERSION=1.0.0-SNAPSHOT
ENV APP_VERSION=${APP_VERSION}

ARG TARGET=target
ENV TARGET=${TARGET}

WORKDIR /opt/app/

RUN yum makecache fast \
&&  yum install -y openssl-libs apr telnet iproute unzip tar gzip hostname dbus sysstat net-tools procps fontconfig \
&&  yum clean all \
&&  rm -rf /var/cache/yum

ADD cicd/run-java.sh /opt/app
RUN ["chmod", "+x", "/opt/app/run-java.sh"]

ADD cicd/client-${ENVIRONMENT}.xml /data/appdatas/cat/client.xml

ADD cicd/agent /opt/app/agent

COPY --from=builder /opt/app/websocket-server/${TARGET}/websocket-server-${APP_VERSION}.jar /opt/app/app.jar

ENTRYPOINT ["/opt/app/run-java.sh"]
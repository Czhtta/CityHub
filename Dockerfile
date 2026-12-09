# 运行镜像：jar 在宿主机构建（mvn -q -DskipTests package），这里只拷贝。
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY target/raredrop-*.jar /app/app.jar
EXPOSE 8081
# 容器 2C/1.5G：堆占 70%，其余给元空间/线程栈/Netty 直接内存
ENV JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+UseG1GC -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]

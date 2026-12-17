FROM bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8 AS hadoop
FROM flume-eclog
COPY --from=hadoop /opt/hadoop-3.2.1 /opt/hadoop
RUN rm -f /opt/flume/lib/guava-11.0.2.jar \
 && cp /opt/hadoop/share/hadoop/common/lib/guava-27.0-jre.jar /opt/flume/lib/ \
 && cp /opt/hadoop/share/hadoop/common/lib/failureaccess-1.0.jar /opt/flume/lib/
ENV HADOOP_HOME=/opt/hadoop
ENV FLUME_CLASSPATH=/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/hdfs/lib/*

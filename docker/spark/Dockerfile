# Spark 3.5 chạy local mode, thêm Iceberg + driver S3.
FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu

USER root

# Iceberg: runtime cho Spark 3.5 (gồm cả HiveCatalog) + AWS bundle cho S3FileIO
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.8.1/iceberg-aws-bundle-1.8.1.jar /opt/spark/jars/
# S3A cho việc đọc file JSON thô từ MinIO (s3a://landing/...). Phiên bản phải khớp hadoop-client 3.3.4 của Spark 3.5.
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
# JDBC driver để publish Gold sang Postgres (serving layer)
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

# Tạo thư mục trước: nếu để COPY --chmod=644 tự tạo, chính thư mục cũng nhận quyền 644 (thiếu x)
# và Spark sẽ âm thầm không đọc được spark-defaults.conf.
RUN mkdir -p /opt/spark/conf /opt/vietjob && chown spark:spark /opt/vietjob
COPY --chmod=644 spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Image gốc không đưa spark-submit / pyspark vào PATH
ENV PATH="/opt/spark/bin:${PATH}"
USER spark
WORKDIR /opt/vietjob

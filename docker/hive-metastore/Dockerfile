# Hive Metastore 3.1.3 — catalog lưu metadata bảng Iceberg (tên bảng -> file metadata trên MinIO).
# Chọn 3.1.3 thay vì 4.x: client Hive 2.3 có sẵn trong Spark 3.5 tương thích ổn định với HMS 3.x,
# còn HMS 4.x đã bỏ một số Thrift API cũ mà client này gọi.
FROM apache/hive:3.1.3

USER root

# 1) Driver Postgres đi kèm (9.4, 2016) không hỗ trợ xác thực scram-sha-256 mặc định của Postgres 16 -> thay bản mới.
# 2) hadoop-aws + AWS SDK có sẵn trong tools/lib nhưng không nằm trong classpath -> copy vào lib của Hive
#    để Metastore tạo được thư mục database/table trên MinIO (s3://).
RUN rm -f /opt/hive/lib/postgresql-9.4.1208.jre7.jar \
 && cp /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-3.1.0.jar \
       /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.271.jar \
       /opt/hive/lib/

ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/

COPY --chmod=644 hive-site.xml /opt/hive/conf/hive-site.xml
COPY --chmod=755 entrypoint.sh /opt/vietjob/entrypoint.sh

USER hive
EXPOSE 9083
ENTRYPOINT ["/opt/vietjob/entrypoint.sh"]

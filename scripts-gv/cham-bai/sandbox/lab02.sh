#!/usr/bin/env bash
# Chạy BÊN TRONG container bigdata-lab (không mạng). Mount:
#   /sv (ro) = src/lab02 của sinh viên · /data (ro) = retail_transactions.csv, products.csv · /ref/sample.txt (ro)
#   /out  (rw) = kết quả thô để cham_bai.py so với đáp án
# Mỗi bước ghi một dòng vào /out/buoc.tsv: <tên>\t<mã thoát>\t<giây>
set -u
export LC_ALL=C
OUT=/out; : > $OUT/buoc.tsv
buoc() {  # buoc <tên> <giới hạn giây> <lệnh...>
  local ten=$1 tg=$2; shift 2; local t0=$(date +%s)
  timeout "$tg" bash -c "$*" > "$OUT/$ten.log" 2>&1; local rc=$?
  printf '%s\t%s\t%s\n' "$ten" "$rc" "$(( $(date +%s) - t0 ))" >> $OUT/buoc.tsv
}
# Hadoop chế độ local: đọc/ghi file:///, không cần HDFS/YARN
mkdir -p /tmp/conf
cp /opt/hadoop/etc/hadoop/log4j.properties /tmp/conf/ 2>/dev/null
cat > /tmp/conf/core-site.xml <<X
<configuration><property><name>fs.defaultFS</name><value>file:///</value></property></configuration>
X
cat > /tmp/conf/mapred-site.xml <<X
<configuration><property><name>mapreduce.framework.name</name><value>local</value></property>
<property><name>mapreduce.task.io.sort.mb</name><value>64</value></property></configuration>
X
export HADOOP_CONF_DIR=/tmp/conf HADOOP_HEAPSIZE_MAX=1g

WC=/sv/wordcount/WordCount.java
if [ -f "$WC" ]; then
  mkdir -p /tmp/wc/classes
  buoc wc_bien_dich 180 "javac -encoding UTF-8 -nowarn -cp \$(hadoop classpath) -d /tmp/wc/classes $WC && jar cf /tmp/wc/wordcount.jar -C /tmp/wc/classes ."
  if [ -f /tmp/wc/wordcount.jar ]; then
    buoc wc_chay        600 "hadoop jar /tmp/wc/wordcount.jar WordCount /ref/sample.txt /tmp/wc/o1 && cat /tmp/wc/o1/part-r-* > $OUT/wc_chay.txt"
    buoc wc_combiner    600 "hadoop jar /tmp/wc/wordcount.jar WordCount -D wordcount.combiner=true /ref/sample.txt /tmp/wc/o2 && cat /tmp/wc/o2/part-r-* > $OUT/wc_combiner.txt"
    buoc wc_partitioner 600 "hadoop jar /tmp/wc/wordcount.jar WordCount -D wordcount.combiner=true -D wordcount.partitioner=true -D mapreduce.job.reduces=2 /ref/sample.txt /tmp/wc/o3 && cp /tmp/wc/o3/part-r-00000 $OUT/wc_p0.txt && cp /tmp/wc/o3/part-r-00001 $OUT/wc_p1.txt"
  fi
fi
S=/sv/streaming
if [ -f $S/mapper_revenue.py ] && [ -f $S/reducer_revenue.py ]; then
  buoc doanh_thu ${TG_DOANH_THU:-600} "python3 $S/mapper_revenue.py < /data/retail_transactions.csv | sort -k1,1 | python3 $S/reducer_revenue.py > $OUT/doanh_thu.txt"
fi
if [ -f $S/mapper_join.py ] && [ -f $S/reducer_join.py ]; then
  buoc join 900 "cat /data/products.csv /data/retail_transactions.csv | python3 $S/mapper_join.py | sort -t\$'\t' -k1,1 -k2,2 | python3 $S/reducer_join.py > $OUT/join.txt"
fi

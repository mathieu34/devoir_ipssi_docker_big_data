📘 TP Kafka-Spark : 


step 3 : 
Pour effectuer des agrégations temporelles sur les données météorologiques consommées depuis Kafka.

Pour Executer un job Spark sur le cluster Spark déjà démarré : 

docker exec -it spark-master \\

&nbsp; /opt/spark/bin/spark-submit \\

&nbsp; --master spark://spark-master:7077 \\

&nbsp; --conf spark.jars.ivy=/tmp/.ivy2 \\

&nbsp; --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.0 \\

&nbsp; /home/jovyan/work/spark.py

📘 TP Kafka-Spark : 



step 3 : 

Pour exécuter un job Spark sur le cluster Spark déjà démarré : 

docker exec -it spark-master \\

&nbsp; /opt/spark/bin/spark-submit \\

&nbsp; --master spark://spark-master:7077 \\

&nbsp; --conf spark.jars.ivy=/tmp/.ivy2 \\

&nbsp; --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.0 \\

&nbsp; /home/jovyan/work/spark.py



step 4 : 



Les commandes dans l’ordre : 



Verifier si y a un topic : 

docker exec -it kafka kafka-topics \\

&nbsp; --bootstrap-server kafka:9092 \\

&nbsp; --list



Créer un topic : 

docker exec -it kafka kafka-topics \\

&nbsp; --bootstrap-server kafka:9092 \\

&nbsp; --create \\

&nbsp; --topic weather\_transformed \\

&nbsp; --partitions 1 \\

&nbsp; --replication-factor 1



Créer le dossier HDFS :

docker exec -it namenode hdfs dfs -mkdir -p /user/spark/weather\_output

docker exec -it namenode hdfs dfs -chown -R spark:spark /user/spark

docker exec -it namenode hdfs dfs -chmod -R 777 /user/spark



Lancer spark : 

docker exec -it spark-master \\

&nbsp; /opt/spark/bin/spark-submit \\

&nbsp; --master spark://spark-master:7077 \\

&nbsp; --conf spark.jars.ivy=/tmp/.ivy2 \\

&nbsp; --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.5.0 \\

&nbsp; --py-files /tmp/hdfs\_libs.zip \\

&nbsp; /home/jovyan/work/spark.py



Lancer le producer kafka : 

docker exec -it jupyter python /home/jovyan/work/weather\_producer.py



verifier HDFS  : 

docker exec -it namenode hdfs dfs -ls /weather\_output

puis

docker exec -it namenode hdfs dfs -cat /weather\_output/part-\*.csv












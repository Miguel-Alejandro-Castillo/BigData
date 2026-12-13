from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# 2) Implemente un script de pySpark streaming que permita conocer cual es el top 3 de los 
# "tipos" de destinos más visitados. NO interesa contar a los destinos "Otro". Esta 
# información debe ser actualizada constantemente. 

def fUpdate(newValues, history):
    if history is None:
        history = 0
    if newValues is None:
        newValues = 0
    else:
        newValues = sum(newValues)
    return newValues + history

sc = SparkContext("local[2]", "Punto 2 - Actividad 3")

ssc = StreamingContext(sc, 15)

path_root = "./"
dirInput = path_root + "datasets/input/Trafico/"

stream = ssc.textFileStream(dirInput)

ssc.checkpoint("buffer_punto2")

# Transformaciones

def mapStream(line):
    parts = line.split("\t")
    destino = parts[4].strip()
    return (destino, 1)

#registros = stream.map(lambda linea: linea.split("\t"))
registros = stream.map(mapStream)

destinos = registros.filter(
    lambda r: bool(r[0]) and r[0] != "Otro"
)

counts = destinos.reduceByKey(lambda a, b: a + b)

resultado = counts.updateStateByKey(fUpdate)

resultado.foreachRDD(
    lambda rdd: print(
        rdd.takeOrdered(3, key=lambda x: -x[1])
    )
)

ssc.start()
ssc.awaitTermination()
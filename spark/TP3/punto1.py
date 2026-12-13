from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

#  1) Implemente un script de pySpark streaming que permita conocer cuántos viajes realizó
# cada vehículo. Recordar que un viaje es una serie de coordenadas que finalizan en un
# destino determinado. Esta información debe ser actualizada constantemente.

def fUpdate(newValues, history):
    if(history == None):
        history = 0
    if(newValues == None):
        newValues = 0
    else:
        newValues = sum(newValues)
    return newValues + history

sc = SparkContext("local[2]", "Punto 1 - Actividad 3")

# Le indicamos la cantidad de segundos que dura la ventana temporal para la 
#recolección de datos del stream
ssc = StreamingContext(sc, 15)

path_root = "./"
dirInput = path_root + "datasets/input/Trafico/"

stream = ssc.textFileStream(dirInput)

ssc.checkpoint("buffer_punto1")

def mapStream(line):
    parts = line.split("\t")
    id_vehiculo = int(parts[0])
    destino = parts[4].strip() # El destino se limpia de espacios en blanco al inicio y al final
    return (id_vehiculo, destino)

# transformaciones
registros = stream.map(mapStream)

viajes = registros.filter(lambda r: bool(r[1]))

counts = viajes.map(lambda r: (r[0], 1)).reduceByKey(lambda a, b: a + b)

resultado = counts.updateStateByKey(fUpdate)
resultado.pprint()

ssc.start()
ssc.awaitTermination()
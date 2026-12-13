from pyspark import SparkContext
from pyspark.streaming import StreamingContext

# 3) Implemente un script de pySpark streaming que permita conocer la cantidad de
# vehículos (distintos) en movimiento por franja horaria. Un vehículo se considera en
# movimiento dentro de una franja horario si al menos registra una geolocalización dentro
# de la propia franja. La duración de la franja horaria es fija.
# Esta información debe ser actualizada constantemente.

def fUpdate(newValues, history):
    if history is None:
        history = 0
    if newValues:
        return 1
    return history

sc = SparkContext("local[2]", "Punto 3 - Actividad 3")

ssc = StreamingContext(sc, 15)

path_root = "./"
dirInput = path_root + "datasets/input/Trafico/"

stream = ssc.textFileStream(dirInput)

ssc.checkpoint("buffer_punto3")

# Transformaciones

def mapStream(line):
    parts = line.split("\t")

    id_vehiculo = int(parts[0])
    timestamp = int(parts[3])

    franja = timestamp // 3000

    return ((franja, id_vehiculo), 1)

registros = stream.map(mapStream)

estado = registros.updateStateByKey(fUpdate)

counts = estado.map(
    lambda r: (r[0][0], 1)
).reduceByKey(lambda a, b: a + b)

resultado = counts.map(
    lambda r: (
        f"{r[0] * 3000} - {(r[0] + 1) * 3000}",
        r[1]
    )
)

resultado.pprint()

ssc.start()
ssc.awaitTermination()
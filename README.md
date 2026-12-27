# Proyectos de Hadoop

Ejercicios de procesamiento de datos con MapReduce (Java) y Apache Pig, ejecutados en un Hadoop local y en AWS EMR con S3.

## Servicios por localidad en Navarra

Cruza cuatro ficheros CSV (empresas, farmacias, restaurantes y alojamientos) y cuenta cuántos hay en cada localidad. Cada fichero tiene su propio *mapper* y un único *reducer* une los resultados.

- Código: [`NavarraDataAnalysis.java`](Ejercicio4a/jar/NavarraDataAnalysis/NavarraDataAnalysis.java)
- Datos: [`Ejercicio4a/input`](Ejercicio4a/input)
- Resultado: [`Ejercicio4a/output`](Ejercicio4a/output)

```text
ABÁRZUZA    Empresas: 0, Farmacias: 0, Alojamientos: 6, Restaurantes: 1
```

Limitación conocida: algunas localidades salen repetidas porque los ficheros no escriben igual el nombre (por ejemplo, `ÚGAR` y `Úcar`).

## Coches eléctricos

Cinco trabajos MapReduce sobre vehículos eléctricos matriculados y estaciones de carga. El repositorio guarda los resultados, no el código Java ni el CSV de vehículos.

| Trabajo | Qué calcula | Resultado |
|---|---|---|
| `ElectricCar` | Vehículos por condado | [`outputEC`](electriccar/output_hdfs/output_ec/outputEC) |
| `ElectricCarTrend` | Vehículos por año del modelo | [`outputECT`](electriccar/output_hdfs/output_ec/outputECT) |
| `ElectricCarTypeAnalysis` | Eléctricos puros e híbridos enchufables | [`outputECTA`](electriccar/output_hdfs/output_ec/outputECTA) |
| `PopularModelByYear` | Modelo más frecuente de cada año | [`outputPMBY`](electriccar/output_hdfs/output_ec/outputPMBY) |
| `EVChargingStationAnalysis` | Estaciones por ciudad y conector | [`outputEVCSA`](electriccar/output_hdfs/output_ec/outputEVCSA) |

## Ejecutar el ejercicio de Navarra

Con Hadoop en marcha y los CSV en HDFS, desde `Ejercicio4a/jar/NavarraDataAnalysis`:

```bash
hadoop com.sun.tools.javac.Main NavarraDataAnalysis.java
jar cf NavarraDataAnalysis.jar NavarraDataAnalysis*.class
hadoop jar NavarraDataAnalysis.jar NavarraDataAnalysis \
  /input/empresas.csv /input/farmacias.csv /input/restaurantes.csv /input/alojamientos.csv /output
```

## Otros ficheros

- `comandos usados en hadoop.sh`: compilación, HDFS y variables de entorno
- `comandos de tareas AWS con EMR.sh`: rutas de S3 usadas en EMR
- `consultas-pig.sh`: las mismas consultas en Pig; la última, que compara servicios y empresas, no funciona
- `configuración de archivos de hadoop.xml`: configuración del Hadoop local

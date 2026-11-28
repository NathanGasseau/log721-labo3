# Étape 1 : compiler le jar avec Maven (pas besoin de Maven installé sur ta machine)
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
# Télécharge les dépendances dans une couche à part (cache Docker tant que le pom ne change pas)
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

# Étape 2 : image Flink officielle + notre jar
# En "application mode", Flink charge automatiquement les jars placés dans /opt/flink/usrlib
FROM flink:1.20-java17
COPY --from=build /build/target/labo3-pipeline.jar /opt/flink/usrlib/labo3-pipeline.jar

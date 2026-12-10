#!/usr/bin/env bash
# Démarrage pseudo-distribué : NameNode + DataNode + ResourceManager + NodeManager + JobHistoryServer
set -u

echo "[p05] JAVA_HOME=${JAVA_HOME}"
echo "[p05] HADOOP_HOME=${HADOOP_HOME}"

# 1. Formatage unique du NameNode (le volume /p05/hdfs persiste entre les redémarrages)
if [ ! -f /p05/hdfs/name/current/VERSION ]; then
  echo "[p05] Formatage du NameNode..."
  hdfs namenode -format -nonInteractive || { echo "[p05] ERREUR: format du NameNode"; exit 1; }
else
  echo "[p05] NameNode déjà formaté, formatage ignoré."
fi

mkdir -p /p05/hdfs/tmp /p05/yarn/local /p05/yarn/logs

# 2. Démarrage des démons
echo "[p05] Démarrage NameNode / DataNode / ResourceManager / NodeManager / JobHistoryServer"
hdfs --daemon start namenode
hdfs --daemon start datanode
yarn --daemon start resourcemanager
yarn --daemon start nodemanager
mapred --daemon start historyserver

# 3. Attente de la sortie du mode safemode (max 120 s)
for i in $(seq 1 60); do
  if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; then
    echo "[p05] HDFS prêt."
    break
  fi
  sleep 2
done

# 4. Arborescence du projet dans HDFS
hdfs dfs -mkdir -p /p05/bronze /p05/silver /p05/gold /p05/warehouse /p05/tmp
hdfs dfs -chmod -R 777 /p05

echo "[p05] noeuds YARN :"
yarn node -list 2>/dev/null || true
echo "[p05] HDFS :"
hdfs dfs -ls /p05 2>/dev/null || true
echo "[p05] Services démarrés. UI NameNode : http://localhost:9870 | UI YARN : http://localhost:8088"

# 5. Garder le conteneur actif et exposer les logs du NameNode
tail -n 20 -F /opt/hadoop/logs/hadoop-root-namenode-*.log 2>/dev/null || tail -f /dev/null

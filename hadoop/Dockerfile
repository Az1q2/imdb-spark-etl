FROM apache/hadoop:3.3.6

USER root

RUN mkdir -p /opt/hadoop/data/namenode /opt/hadoop/data/datanode \
	&& chown -R hadoop:users /opt/hadoop/data

USER hadoop

FROM apache/hadoop:3.5.0

# Direktorijumi se kreiraju unapred da bi novi Docker volumeni dobili ispravna prava.
USER root
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/yarn/timeline \
    && chown -R hadoop:hadoop /hadoop
COPY --chown=hadoop:users config/ /opt/hadoop/etc/hadoop/

USER hadoop
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "/opt/starter.sh"]

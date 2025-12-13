const path_q = require('path');
const fs_q = require('fs');

class QuorumManager {
  constructor(nodeId, gossipManager, raftElection, mqttClient) {
    this.nodeId = nodeId;
    this.gossipManager = gossipManager;
    this.raftElection = raftElection;
    this.mqttClient = mqttClient;

    this.pendingOperations = new Map();
    this.QUORUM_TIMEOUT = 5000;
    this.QUORUM_WAL_FILE = path_q.join(__dirname, `quorum_wal_${nodeId}.log`);

    this.startQuorumProtocol();
  }

  startQuorumProtocol() {
    // Suscribirse a todos los mensajes de replicación
    this.mqttClient.subscribe('replication/#');
    console.log(`[QUORUM] Protocolo iniciado para ${this.nodeId}`);
  }

  async proposeOperation(operation) {
    if (!this.raftElection || !this.raftElection.isLeader || !this.raftElection.isLeader()) {
      throw new Error('Solo el líder puede proponer operaciones');
    }

    const operationId = `${this.nodeId}-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
    const clusterSize = this.gossipManager.getClusterSize();
    const quorumSize = Math.floor(clusterSize / 2) + 1;

    console.log(`[QUORUM] Proponiendo operación ${operationId}: ${operation.type} (requiere ${quorumSize}/${clusterSize} ACKs)`);

    let resolveFn, rejectFn;
    const operationPromise = new Promise((resolve, reject) => {
      resolveFn = resolve;
      rejectFn = reject;

      const opData = {
        operation: operation,
        acks: new Set([this.nodeId]),
        quorumSize: quorumSize,
        timestamp: Date.now(),
        resolve: resolve,
        reject: reject
      };

      this.pendingOperations.set(operationId, opData);

      opData.timeout = setTimeout(() => {
        if (this.pendingOperations.has(operationId)) {
          console.log(`[QUORUM] Timeout para operación ${operationId}`);
          this.pendingOperations.delete(operationId);
          reject(new Error('Quorum timeout'));
        }
      }, this.QUORUM_TIMEOUT);
    });

    const proposal = {
      type: 'PROPOSE',
      operationId: operationId,
      leaderId: this.nodeId,
      term: this.raftElection.getCurrentTerm(),
      operation: operation,
      timestamp: Date.now()
    };

    this.mqttClient.publish('replication/propose', JSON.stringify(proposal), { qos: 1 });

    try {
      await operationPromise;
      console.log(`[QUORUM] Quórum alcanzado para ${operationId}`);
      this.broadcastCommit(operationId, operation);
      return { success: true, operationId };
    } catch (error) {
      console.log(`[QUORUM] Quórum NO alcanzado: ${error.message}`);
      return { success: false, error: error.message };
    }
  }

  handleReplicationMessage(topic, payload) {
    let messageObj;
    try {
      const raw = payload && payload.toString ? payload.toString() : payload;
      messageObj = JSON.parse(raw);
    } catch (e) {
      console.warn('[QUORUM] Mensaje de replicación no JSON');
      return;
    }

    switch (messageObj.type) {
      case 'PROPOSE':
        this.handleProposal(messageObj);
        break;
      case 'ACK':
        this.handleAck(messageObj);
        break;
      case 'COMMIT':
        this.handleCommit(messageObj);
        break;
      default:
        console.warn(`[QUORUM] Tipo de mensaje desconocido: ${messageObj.type}`);
    }
  }

  handleProposal(proposal) {
    console.log(`[QUORUM] Propuesta recibida: ${proposal.operationId} de ${proposal.leaderId} (${proposal.operation.type})`);

    const currentLeader = this.raftElection.getLeaderId && this.raftElection.getLeaderId();
    if (proposal.leaderId !== currentLeader) {
      console.log(`[QUORUM] Propuesta de líder no reconocido: ${proposal.leaderId} (líder actual: ${currentLeader})`);
      return;
    }

    if (proposal.term < this.raftElection.getCurrentTerm()) {
      console.log(`[QUORUM] Propuesta con term obsoleto: ${proposal.term}`);
      return;
    }

    try {
      this.writeToLocalWal(proposal.operation, 'PROPOSED', proposal.operationId);

      const ack = {
        type: 'ACK',
        operationId: proposal.operationId,
        nodeId: this.nodeId,
        term: this.raftElection.getCurrentTerm(),
        timestamp: Date.now()
      };

      this.mqttClient.publish('replication/ack', JSON.stringify(ack), { qos: 1 });
      console.log(`[QUORUM] ACK enviado para ${proposal.operationId}`);
    } catch (error) {
      console.log(`[QUORUM] Error escribiendo WAL: ${error.message}`);
    }
  }

  handleAck(ack) {
    if (!this.raftElection.isLeader()) return;

    const opData = this.pendingOperations.get(ack.operationId);
    if (!opData) return;

    opData.acks.add(ack.nodeId);
    console.log(`[QUORUM] ACK de ${ack.nodeId} para ${ack.operationId} (${opData.acks.size}/${opData.quorumSize})`);

    if (opData.acks.size >= opData.quorumSize) {
      clearTimeout(opData.timeout);
      this.pendingOperations.delete(ack.operationId);
      try { opData.resolve(); } catch (e) { /* ignore */ }
    }
  }

  broadcastCommit(operationId, operation) {
    const commit = {
      type: 'COMMIT',
      operationId: operationId,
      leaderId: this.nodeId,
      operation: operation,
      term: this.raftElection.getCurrentTerm(),
      timestamp: Date.now()
    };

    this.mqttClient.publish('replication/commit', JSON.stringify(commit), { qos: 1 });
    console.log(`[QUORUM] COMMIT broadcast para ${operationId}`);

    // Aplicar localmente (líder)
    try { this.applyOperation(operation); } catch (e) { console.error(e); }
  }

  handleCommit(commit) {
    console.log(`[QUORUM] COMMIT recibido: ${commit.operationId} (${commit.operation.type})`);
    this.writeToLocalWal(commit.operation, 'COMMITTED', commit.operationId);
    try { this.applyOperation(commit.operation); } catch (e) { console.error(e); }
  }

  writeToLocalWal(operation, status, operationId = null) {
    const walLine = `${Date.now()}|${status}|${operationId || 'N/A'}|${JSON.stringify(operation)}\n`;
    try { fs_q.appendFileSync(this.QUORUM_WAL_FILE, walLine); } catch (error) { console.error(`[QUORUM] Error escribiendo WAL: ${error.message}`); throw error; }
  }

  applyOperation(operation) {
    console.log(`[QUORUM] Aplicando operación (default): ${JSON.stringify(operation)}`);
  }

  hasQuorum() {
    const clusterSize = this.gossipManager.getClusterSize();
    const aliveNodes = (this.gossipManager.getAliveNodes && this.gossipManager.getAliveNodes().length) || clusterSize;
    const quorumSize = Math.floor(clusterSize / 2) + 1;
    return aliveNodes >= quorumSize;
  }

  getRequiredQuorumSize() {
    const clusterSize = this.gossipManager.getClusterSize();
    return Math.floor(clusterSize / 2) + 1;
  }

  getQuorumStats() {
    return {
      clusterSize: this.gossipManager.getClusterSize(),
      aliveNodes: (this.gossipManager.getAliveNodes && this.gossipManager.getAliveNodes().length) || 0,
      requiredQuorum: this.getRequiredQuorumSize(),
      hasQuorum: this.hasQuorum(),
      pendingOperations: this.pendingOperations.size
    };
  }

  recoverFromWal() {
    if (!fs_q.existsSync(this.QUORUM_WAL_FILE)) { console.log('[QUORUM] No hay WAL para recuperar'); return; }

    const fileContent = fs_q.readFileSync(this.QUORUM_WAL_FILE, 'utf-8');
    const lines = fileContent.split('\n');

    let recoveredOps = 0;

    lines.forEach(line => {
      if (!line.trim()) return;
      const parts = line.split('|');
      if (parts.length < 4) return;
      const status = parts[1];
      const operationId = parts[2];
      try {
        const operation = JSON.parse(parts[3]);
        if (status === 'COMMITTED') {
          this.applyOperation(operation);
          recoveredOps++;
        }
      } catch (e) { /* ignore */ }
    });

    console.log(`[QUORUM] Estado recuperado: ${recoveredOps} operaciones committed`);
  }
}

module.exports = QuorumManager;

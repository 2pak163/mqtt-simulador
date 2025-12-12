class RaftElection {
  constructor(nodeId, priority, gossipManager, mqttClient) {
    this.nodeId = nodeId;
    this.priority = priority;
    this.gossipManager = gossipManager;
    this.mqttClient = mqttClient;

    this.onBecomeLeader = null;      // ← Callback cuando me convierto en líder
    this.onStepDown = null;          // ← Callback cuando dejo de ser líder

    // Estado de Raft
    this.currentTerm = 0;
    this.votedFor = null;          // A quién voté en este term
    this.role = 'FOLLOWER';        // FOLLOWER | CANDIDATE | LEADER
    this.currentLeader = null;
    this.votesReceived = new Set();

    // Timeouts
    this.electionTimeout = null;
    this.heartbeatInterval = null;
    this.HEARTBEAT_INTERVAL = 2000;
    this.ELECTION_TIMEOUT_MIN = 15000;
    this.ELECTION_TIMEOUT_MAX = 20000;

    this.quorumFailureCount = 0;

    // Quorum tracking
    this.lastHeartbeatFromLeader = Date.now();
    this.reachableNodes = new Set();

    this.startElectionProtocol();
  }

  startElectionProtocol() {
    // Suscribirse a mensajes de elección
    this.mqttClient.subscribe('election/term/#');

    // Resetear election timeout
    this.resetElectionTimeout();
  }

  // Manejar mensajes de elección
  handleElectionMessage(topic, payload) {
    const message = JSON.parse(payload.toString());

    // REGLA GLOBAL: Si veo un term mayor, actualizo el mío
    if (message.term > this.currentTerm) {
      console.log(`[RAFT] Term mayor detectado: ${message.term} > ${this.currentTerm}`);
      this.currentTerm = message.term;
      this.votedFor = null;
      this.stepDownToFollower();
    }

    switch (message.type) {
      case 'REQUEST_VOTE':
        this.handleVoteRequest(message);
        break;
      case 'VOTE_RESPONSE':
        this.handleVoteResponse(message);
        break;
      case 'HEARTBEAT':
        this.handleHeartbeat(message);
        break;
      case 'HEARTBEAT_ACK':
        this.handleHeartbeatAck(message);
        break;
    }
  }

  // Election timeout: si no hay heartbeat del líder, iniciar elección
  resetElectionTimeout() {
    if (this.electionTimeout) {
      clearTimeout(this.electionTimeout);
    }

    const timeout = Math.random() * 
      (this.ELECTION_TIMEOUT_MAX - this.ELECTION_TIMEOUT_MIN) + 
      this.ELECTION_TIMEOUT_MIN;

    this.electionTimeout = setTimeout(() => {
      if (this.role !== 'LEADER') {
        console.log(`[RAFT] Election timeout, iniciando elección (Term ${this.currentTerm + 1})`);
        this.startElection();
      }
    }, timeout);
  }

  // Iniciar elección
  startElection() {
    // Incrementar term y votar por mí mismo
    this.currentTerm++;
    this.votedFor = this.nodeId;
    this.role = 'CANDIDATE';
    this.votesReceived.clear();
    this.votesReceived.add(this.nodeId);

    console.log(`[RAFT] Iniciando elección para Term ${this.currentTerm}`);

    // Solicitar votos a todos los nodos vivos
    const aliveNodes = this.gossipManager.getAliveNodes();
    const voteRequest = {
      type: 'REQUEST_VOTE',
      term: this.currentTerm,
      candidateId: this.nodeId,
      candidatePriority: this.priority,
      timestamp: Date.now()
    };

    this.mqttClient.publish('election/term/vote_request', JSON.stringify(voteRequest), {
      qos: 1
    });

    // Timeout para la elección
    setTimeout(() => {
      if (this.role === 'CANDIDATE') {
        console.log(`[RAFT] Elección timeout, reiniciando...`);
        this.startElection();
      }
    }, 3000);
  }

  // Manejar solicitud de voto
  handleVoteRequest(message) {
    console.log(`[RAFT] Solicitud de voto de ${message.candidateId} para Term ${message.term}`);

    let voteGranted = false;

    // Condiciones para otorgar voto:
    // 1. El term del candidato es >= mi term actual
    // 2. No he votado en este term, O voté por este mismo candidato
    // 3. (Opcional) El candidato tiene prioridad >= que yo
    if (message.term >= this.currentTerm) {
      if (this.votedFor === null || this.votedFor === message.candidateId) {
        voteGranted = true;
        this.votedFor = message.candidateId;
        this.currentTerm = message.term;
        console.log(`[RAFT] Voto otorgado a ${message.candidateId} para Term ${message.term}`);
      } else {
        console.log(`[RAFT] Voto denegado: ya voté por ${this.votedFor} en Term ${this.currentTerm}`);
      }
    } else {
      console.log(`[RAFT] Voto denegado: term obsoleto ${message.term} < ${this.currentTerm}`);
    }

    // Responder
    const voteResponse = {
      type: 'VOTE_RESPONSE',
      term: this.currentTerm,
      voteGranted: voteGranted,
      voterId: this.nodeId,
      candidateId: message.candidateId
    };

    this.mqttClient.publish(`election/term/vote_response`, JSON.stringify(voteResponse), {
      qos: 1
    });

    // Si otorgué el voto, resetear election timeout
    if (voteGranted) {
      this.resetElectionTimeout();
    }
  }

  // Manejar respuesta de voto
  handleVoteResponse(message) {
    // Solo procesar si soy candidato y es mi term
    if (this.role !== 'CANDIDATE' || message.candidateId !== this.nodeId) {
      return;
    }

    if (message.term > this.currentTerm) {
      this.stepDownToFollower();
      return;
    }

    if (message.voteGranted && message.term === this.currentTerm) {
      this.votesReceived.add(message.voterId);
      console.log(`[RAFT] Voto recibido de ${message.voterId} (${this.votesReceived.size} votos)`);

      // Verificar si gané
      const clusterSize = this.gossipManager.getClusterSize();
      const quorumSize = Math.floor(clusterSize / 2) + 1;

      if (this.votesReceived.size >= quorumSize) {
        this.becomeLeader();
      }
    }
  }

  // Convertirse en líder
  becomeLeader() {
    console.log(`[RAFT] ¡SOY EL NUEVO LÍDER! (Term ${this.currentTerm})`);
    this.role = 'LEADER';
    this.currentLeader = this.nodeId;

    // Cancelar election timeout
    if (this.electionTimeout) {
      clearTimeout(this.electionTimeout);
    }

    // Iniciar envío de heartbeats
    this.startHeartbeats();

    // Anunciar victoria
    const victoryMessage = {
      type: 'LEADER_ANNOUNCEMENT',
      leaderId: this.nodeId,
      term: this.currentTerm,
      timestamp: Date.now()
    };

    this.mqttClient.publish('election/coordinator', JSON.stringify(victoryMessage), {
      qos: 1,
      retain: true
    });

    // Llamar callback si está definido
    if (this.onBecomeLeader) {
      console.log('[RAFT] Llamando onBecomeLeader callback...');
      this.onBecomeLeader();
    }
  }

  // Enviar heartbeats como líder
  startHeartbeats() {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }

    this.heartbeatInterval = setInterval(() => {
      if (this.role === 'LEADER') {
        this.sendHeartbeat();

        //Dar tiempo para recibir ACKs
        setTimeout(()=>{
          if(this.role === 'LEADER'){
            this.checkQuorum();
          }
        },1500);
      }
    }, this.HEARTBEAT_INTERVAL);

    // Enviar heartbeat inmediato
    this.sendHeartbeat();
  }

  // Enviar un heartbeat
  sendHeartbeat() {
    const heartbeat = {
      type: 'HEARTBEAT',
      leaderId: this.nodeId,
      term: this.currentTerm,
      timestamp: Date.now()
    };

    this.mqttClient.publish('election/term/heartbeat', JSON.stringify(heartbeat), {
      qos: 1
    });

    // Resetear contador de nodos alcanzables
    this.reachableNodes.clear();
    this.reachableNodes.add(this.nodeId); // Yo siempre soy alcanzable
  }

  // Manejar heartbeat recibido
  handleHeartbeat(message) {
    // Si el heartbeat es de un term mayor, reconocer nuevo líder
    if (message.term >= this.currentTerm) {
      this.currentTerm = message.term;
      this.currentLeader = message.leaderId;
      this.lastHeartbeatFromLeader = Date.now();

      if (this.role !== 'FOLLOWER') {
        console.log(`[RAFT] Reconociendo líder ${message.leaderId} con Term ${message.term}`);
        this.stepDownToFollower();
      }

      // Resetear election timeout
      this.resetElectionTimeout();

      // Responder con ACK
      const ack = {
        type: 'HEARTBEAT_ACK',
        followerId: this.nodeId,
        term: this.currentTerm,
        timestamp: Date.now()
      };

      this.mqttClient.publish('election/term/heartbeat_ack', JSON.stringify(ack), {
        qos: 1
      });
    }
  }

  // Manejar ACK de heartbeat (solo para líder)
  handleHeartbeatAck(message) {
    if (this.role === 'LEADER' && message.term === this.currentTerm) {
      this.reachableNodes.add(message.followerId);
    }
  }

  // Verificar quórum (Safety rule)
  checkQuorum() {
    const clusterSize = this.gossipManager.getClusterSize();
    const quorumSize = Math.floor(clusterSize / 2) + 1;
    const reachableCount = this.reachableNodes.size;

    console.log(`[RAFT] Quorum check: ${reachableCount}/${clusterSize} nodos alcanzables (necesito ${quorumSize})`);

    // Solo dimitir si falla el quórum MÚLTIPLES veces consecutivas
    if (reachableCount < quorumSize) {
        // Inicializar contador si no existe
        if (!this.quorumFailureCount) this.quorumFailureCount = 0;
        
        this.quorumFailureCount++;

        // Solo dimitir después de 5 fallos consecutivos
        if (this.quorumFailureCount >= 3) {
          this.stepDownToFollower();
        }
    } else {
        // Resetear contador si el quórum está bien
        this.quorumFailureCount = 0;
    }
  }

  // Dimitir y convertirse en follower
  stepDownToFollower() {
    const wasLeader = this.role === 'LEADER';
    if (this.role === 'LEADER') {
      console.log(`[RAFT] Dimitiendo como líder (Term ${this.currentTerm})`);
      
      // Limpiar heartbeats
      if (this.heartbeatInterval) {
        clearInterval(this.heartbeatInterval);
        this.heartbeatInterval = null;
      }
    }

    this.role = 'FOLLOWER';
    this.votesReceived.clear();
    this.resetElectionTimeout();

    if (wasLeader && this.onStepDown) {
      console.log('[RAFT] Llamando onStepDown callback...');
      this.onStepDown();
    }
  }

  // Getters
  isLeader() {
    return this.role === 'LEADER';
  }

  getLeaderId() {
    return this.currentLeader;
  }

  getCurrentTerm() {
    return this.currentTerm;
  }
}

module.exports = RaftElection;
class GossipManager{
    constructor(nodeId, priority, mqttClient){
        this.nodeId = nodeId;
        this.priority = priority;
        this.mqttClient = mqttClient;

        //vista local del mundo
        this.knownNodes = new Map();
        this.knownNodes.set(nodeId, {
            lastSeen: Date.now(),
            status: 'ALIVE',
            metadata: {priority: this.priority}
        });

        //constantes
        this.GOSSIP_INTERVAL = 2000;
        this.SUSPECT_THRESHOLD = 10000; // 10 segundos
        this.DEAD_THRESHOLD = 20000; // 20 segundos

        this.startGossipProtocol();
    }

    startGossipProtocol(){
        // suscribirse a mensajes de gossip
        this.mqttClient.subscribe("gossip/membership",(err)=>{
            if(!err) console.log("[GOSSIP] Suscrito a gossip/membership");
        });

        //Anunciar presencial inicial
        this.announcePresence();

        //loop 1: enviar mensajes de gossip cada 2 segundos
        setInterval(()=>this.propagateGossip(), this.GOSSIP_INTERVAL)

        //loop 2: revisar estado de nodos cada 1 segundo
        setInterval(()=>this.detectFailures(), 1000)
    }

    // Anunciar presencia en la red
    announcePresence(){
        const announcement = {
            type: "JOIN",
            nodeId: this.nodeId,
            timestamp: Date.now(),
            metadata: {priority: this.priority}
        };

        this.mqttClient.publish("gossip/membership", JSON.stringify(announcement),{
            qos: 1,
            retain: false
        });

        console.log(`[GOSSIP] Anunciando presencia: ${this.nodeId}`);
    }

    propagateGossip(){
        // Obtener nodo random (excepto uno mismo y nodos muertos)
        const otherNodes = Array.from(this.knownNodes.keys())
        .filter(id => id !== this.nodeId && this.knownNodes.get(id).status !== "DEAD");
        
        if (otherNodes.length === 0){
            console.log('[GOSSIP] No hay otros nodos para gossipear');
             return;
        }

        //Selección aleatoria
        const targetNode = otherNodes[Math.floor(Math.random()*otherNodes.length)];

        const gossipMessage = {
            type: "GOSSIP",
            from: this.nodeId,
            to: targetNode,
            timestamp: Date.now(),
            membershipView: this.serializeMembershipView()
        };

        this.mqttClient.publish("gossip/membership", JSON.stringify(gossipMessage),{
            qos: 1,
        });

        console.log(`[GOSSIP] Enviando vista a ${targetNode} (${this.knownNodes.size} nodos conocidos)`)
    }

    // Serializador para la vista de membresía para enviarla
    serializeMembershipView(){
        const view = {};
        this.knownNodes.forEach((info, nodeId)=>{
            view[nodeId]={
                lastSeen: info.lastSeen,
                status: info.status,
                metadata: info.metadata 
            };
        });
        return view;
    }

    handleGossipMessage(topic, payload){
        const message = JSON.parse(payload.toString());
        const now = Date.now();

        switch(message.type){
            // Un nuevo nodo se anuncia
            case "JOIN":
                this.mergeNode(message.nodeId,{
                    lastSeen: now,
                    status: 'ALIVE',
                    metadata: message.metadata
                });
                console.log(`[GOSSIP] Nodo nuevo detectado: ${message.nodeId}`);
                break;
            // Recibir vista del mundo de otro nodo
            case "GOSSIP":
                if(message.to === this.nodeId || !message.to){
                    this.mergeMembershipView(message.membershipView);
                    console.log(`[GOSSIP] Vista recibida de ${message.from}`)
                }
                break;
            // Un nodo anuncia su retiro
            case "LEAVE":
                this.mergeNode(message.nodeId,{
                    lastSeen: now,
                    status: 'DEAD',
                    metadata: message.metadata
                });
                console.log(`[GOSSIP] Nodo salió: ${message.nodeId}`);
                break;
        }
    }

    mergeMembershipView(remoteView){
        let changes = 0;
        Object.entries(remoteView).forEach(([nodeId, remoteInfo])=>{
            const localInfo = this.knownNodes.get(nodeId);

            // Si no conocía este nodo, lo agrego
            if (!localInfo){
               this.knownNodes.set(nodeId, remoteInfo); 
               changes++;
               console.log(`[GOSSIP] Nuevo nodo descubierto: ${nodeId}`);
               return;
            }

            // Si el timestamp remoto es más reciente, actualizo la info local
            if (remoteInfo.lastSeen > localInfo.lastSeen){
                this.knownNodes.set(nodeId, {
                    ...localInfo,
                    lastSeen: remoteInfo.lastSeen,
                    status: remoteInfo.status
                });
                changes++;
            }
        });

        if (changes > 0){
            console.log(`[GOSSIP] Vista actualizada (${changes} cambios, total: ${this.knownNodes.size} nodos)`);
        }
    };

    //Merge de un solo nodo

    mergeNode(nodeId, newInfo){
        const localInfo = this.knownNodes.get(nodeId);

        if (!localInfo || newInfo.lastSeen > localInfo.lastSeen){
            this.knownNodes.set(nodeId, newInfo)
        }
    };

    // Detector de fallos

    detectFailures(){
        const now = Date.now();
        let changes = false;

        this.knownNodes.forEach((info, nodeId)=>{
            if (nodeId === this.nodeId){
                // Actualizo mi propio timestamp
                info.lastSeen = now;
                return;
            }

            const timeSinceLastSeen = now - info.lastSeen;

            if (timeSinceLastSeen > this.DEAD_THRESHOLD && info.status !== "DEAD"){
                console.log(`[GOSSIP] Nodo DEAD: ${nodeId} (sin señal por ${timeSinceLastSeen}ms)`)
                info.status = "DEAD";
                changes = true;
            } else if(timeSinceLastSeen > this.SUSPECT_THRESHOLD && info.status === "ALIVE"){
                console.log(`[GOSSIP] Nodo SUSPECT: ${nodeId} (sin señal por ${timeSinceLastSeen}ms)`)
                info.status = "SUSPECT";
                changes = true;
            };
        });

        // Si hubo cambios, propagar inmediatamente
        if (changes){
            this.propagateGossip();
        }
    }

    // Propagar rumor de muerte

    propagateDeathRumor(deadNodeId){
        const deathMessage = {
            type: "DEATH_RUMOR",
            deadNode: deadNodeId,
            reportedBy: this.nodeId,
            timestamp: Date.now()
        };

        this.mqttClient.publish("gossip/membership", JSON.stringify(deathMessage),{
            qos: 1,
        });
    }

    // Obtener lista de nodos vivos
    getAliveNodes(){
        return Array.from(this.knownNodes.entries())
        .filter(([_, info])=> info.status === "ALIVE")
        .map(([nodeId, info])=>({nodeId, ...info}));
    }

    // Obtener tamaño del cluster
    getClusterSize(){
        return this.getAliveNodes().length;
    }

    // limpiar al salir

    announceLeave(){
        const leaveMessage ={
            type: "LEAVE",
            nodeId: this.nodeId,
            timestamp: Date.now()
        };

        this.mqttClient.publish("gossip/membership", JSON.stringify(leaveMessage),{
            qos: 1,
        });
    }
}

module.exports = GossipManager;
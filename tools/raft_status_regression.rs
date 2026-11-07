// Injected only into an isolated copy of historical 09c328a's node test module.
// The original must fail; the one-line status-index diagnostic correction passes.
    #[tokio::test]
    async fn status_frontier_must_match_state_hash() {
        let dir = std::env::temp_dir().join(format!("rm-raft-status-{}", now_us()));
        let peers = vec![(2, "127.0.0.1:1".to_string()), (3, "127.0.0.1:1".to_string())];
        let mut cfg = NodeConfig::new(1, peers, dir.clone());
        cfg.fsync = false;
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (job_tx, _jobs) = std::sync::mpsc::channel();
        let slow: Slowdown = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
        let (mut node, _tasks) = Node::assemble(cfg, &events_tx, job_tx, slow, Arc::new(AtomicBool::new(false)), Arc::new(NetStats::default())).unwrap();
        node.on_event(Event::Peer(2, PeerMsg::Raft(crate::raft::RaftMsg::Append {
            term: 1, prev_index: 0, prev_term: 0,
            entries: vec![crate::raft::Entry {term: 1,index: 1,cmd: Command {origin: 2,seq: 1,ts_ms: 1,kind: CmdKind::Noop}}],
            commit: 1, seq: 1,
        })));
        for _ in 0..8 {
            if node.raft.applied_index() > node.sm.applied { break; }
            let event = tokio::time::timeout(Duration::from_secs(2), events_rx.recv()).await.unwrap().unwrap();
            node.on_event(event);
        }
        assert_eq!((node.raft.applied_index(), node.sm.applied), (1, 0), "fixture must expose queued application before pump");
        let before = node.status(true);
        assert_eq!((before.applied, before.state_hash), (node.sm.applied, node.sm.hash()), "status index must identify its hashed state");
        node.pump();
        let after = node.status(true);
        assert_eq!((after.applied, after.state_hash), (1, node.sm.hash()));
        let _ = std::fs::remove_dir_all(dir);
    }

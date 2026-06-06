use actix::{Actor, Addr, Context};

use crate::communication_handler::CommunicationHandler;

pub struct Acceptor {
    #[allow(dead_code)]
    bind_addr: String,
    #[allow(dead_code)]
    target: Addr<CommunicationHandler>,
}

impl Acceptor {
    pub fn new(bind_addr: String, target: Addr<CommunicationHandler>) -> Self {
        Self { bind_addr, target }
    }
}

impl Actor for Acceptor {
    type Context = Context<Self>;
}

//! Exercise the private connector without exposing a backend option to library users

#[path = "../../src/gcs/direct/alts.rs"]
mod alts;
#[path = "../../src/gcs/direct/connector.rs"]
mod connector;
#[path = "../../src/gcs/grpc/wire/handshaker.rs"]
mod handshaker;
#[path = "gcs_alts_mock.rs"]
mod mock;
#[path = "../../src/gcs/direct/record.rs"]
mod record;

use http::uri::PathAndQuery;
use tonic::{Request, client::Grpc};
use tonic_prost::ProstCodec;

#[tokio::test]
async fn get_object_over_fragmented_alts() {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let (local, peer, mut calls) = mock::start().await;
        let config = alts::test_support::local(local, mock::ACCOUNT);
        let mut client = Grpc::new(
            connector::AltsConnector::connect(peer, config)
                .await
                .unwrap(),
        );
        client.ready().await.unwrap();
        let mut request = Request::new(mock::GetObject {
            name: "x".repeat(9000),
        });
        request
            .metadata_mut()
            .insert("authorization", "Bearer bound".parse().unwrap());
        let object: mock::Object = client
            .unary(
                request,
                PathAndQuery::from_static(mock::PATH),
                ProstCodec::default(),
            )
            .await
            .unwrap()
            .into_inner();
        assert_eq!(object.name, "x".repeat(9000));
        assert_eq!(calls.recv().await, Some(()));
    })
    .await
    .unwrap();
}

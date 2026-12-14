Each hex line is one protobuf response. The six ADS and five RLS responses
follow the decoded google-c2p capture with grpc-go f3c26c55 and Envoy
9c4befd3c419. The field numbers come from the decoded messages. IDs, versions,
ports, targets and header data use aliases. Each EDS group retains one socket
with a documentation address. The DNS placeholder uses the public Storage
hostname. The test maps sockets to a synthetic address before admission and
uses a loopback connection with test keys. The localhost certificate uses
the existing CloudFront test key.

"""ClassSync Web Gateway.

Gateway web lokal yang menjembatani Browser UI <-> Web Gateway <-> server
ClassSync (TCP 8888 / UDP 8889). Gateway TIDAK menggantikan core socket: untuk
tiap sesi browser ia membuka koneksi TCP sungguhan ke server (memakai
``client.tcp_client.TCPClient``) dan mengirim heartbeat UDP
(``client.udp_client.UDPHeartbeat``), lalu meneruskan event TCP ke browser
lewat WebSocket secara real-time.
"""

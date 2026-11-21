// SPDX-License-Identifier: MPL-2.0
// Untagged Ethernet. Only the benchmark's ARP and broker TCP traffic enter AF_XDP.
typedef unsigned char u8;
typedef unsigned int u32;
#define SEC(s) __attribute__((section(s), used))
struct xdp_md { u32 data, data_end, data_meta, ingress_ifindex, rx_queue_index; };
struct map_def { u32 type, key_size, value_size, max_entries, map_flags; };
struct map_def SEC("maps") CLIENT_IPS = { 1, 4, 1, 1024, 0 };
struct map_def SEC("maps") BROKER = { 1, 8, 1, 1, 0 };
struct map_def SEC("maps") SOCKETS = { 17, 4, 4, 256, 0 };
static void *(*lookup)(void *, const void *) = (void *)1;
static long (*redirect)(void *, u32, u32) = (void *)51;
enum { PASS = 2 };

SEC("xdp") int mqtt_ingress(struct xdp_md *ctx) {
    u8 *p = (void *)(long)ctx->data, *end = (void *)(long)ctx->data_end;
    if (p + 14 > end) return PASS;
    u32 dest;
    if (p[12] == 8 && p[13] == 6) {
        if (p + 42 > end || p[18] != 6 || p[19] != 4) return PASS;
        __builtin_memcpy(&dest, p + 38, 4);
    } else if (p[12] == 8 && p[13] == 0) {
        if (p + 34 > end || p[23] != 6 || (p[14] >> 4) != 4) return PASS;
        u32 ihl = (p[14] & 15) * 4;
        u8 *tcp = p + 14 + ihl;
        if (ihl < 20 || tcp + 4 > end || (p[20] & 63) || p[21]) return PASS;
        u8 peer[8] = {};
        __builtin_memcpy(peer, p + 26, 4);
        __builtin_memcpy(peer + 4, tcp, 2);
        if (!lookup(&BROKER, peer)) return PASS;
        __builtin_memcpy(&dest, p + 30, 4);
    } else return PASS;
    if (!lookup(&CLIENT_IPS, &dest)) return PASS;
    return redirect(&SOCKETS, ctx->rx_queue_index, PASS);
}
char SEC("license") program_license[] = "MPL-2.0";

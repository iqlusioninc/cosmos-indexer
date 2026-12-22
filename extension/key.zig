// Compile the standard library BLAKE3 implementation into a tiny, standalone
// module. A fresh instance is local to the popup. No signing keys enter it.
const std = @import("std");

var raw: [32]u8 = undefined;
var result: [16]u8 = undefined;

export fn input() usize {
    return @intFromPtr(&raw);
}

export fn address(coin: u32, len: u32) usize {
    if (len != 20 and len != 32) return 0;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("cosmos-edge:v1");
    var be: [4]u8 = undefined;
    std.mem.writeInt(u32, &be, coin, .big);
    hash.update(&be);
    hash.update(raw[0..len]);
    hash.final(&result);
    @memset(&raw, 0);
    return @intFromPtr(&result);
}

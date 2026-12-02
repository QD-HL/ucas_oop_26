// Copyright (c) 2023 Institute of Software, Chinese Academy of Sciences
// Ripple is licensed under Mulan PSL v2.
// You can use this software according to the terms and conditions of the Mulan PSL v2.
// You may obtain a copy of Mulan PSL v2 at:
//          http://license.coscl.org.cn/MulanPSL2
// THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
// MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
// See the Mulan PSL v2 for more details.

package ripple.common.tcp;

import io.netty.handler.codec.CorruptedFrameException;
import io.netty.handler.codec.TooLongFrameException;

import java.io.ByteArrayOutputStream;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

/**
 * Default {@link FrameCompressor} backed by JDK Deflate / Inflate with per-thread
 * {@link Deflater} / {@link Inflater} reuse and configurable compression level.
 */
public final class DeflateFrameCompressor implements FrameCompressor {
    public static final DeflateFrameCompressor INSTANCE =
            new DeflateFrameCompressor(Deflater.DEFAULT_COMPRESSION);
    public static final DeflateFrameCompressor FAST =
            new DeflateFrameCompressor(Deflater.BEST_SPEED);

    private final int compressionLevel;
    private final ThreadLocal<Deflater> deflaterPool;
    private final ThreadLocal<Inflater> inflaterPool;

    public DeflateFrameCompressor(int compressionLevel) {
        this.compressionLevel = compressionLevel;
        this.deflaterPool = ThreadLocal.withInitial(() -> new Deflater(this.compressionLevel));
        this.inflaterPool = ThreadLocal.withInitial(Inflater::new);
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    @Override
    public byte[] compress(byte[] raw) {
        Deflater deflater = deflaterPool.get();
        deflater.reset();
        deflater.setInput(raw);
        deflater.finish();
        ByteArrayOutputStream baos = new ByteArrayOutputStream(raw.length);
        byte[] buffer = new byte[512];
        while (!deflater.finished()) {
            int count = deflater.deflate(buffer);
            if (count > 0) {
                baos.write(buffer, 0, count);
            }
        }
        return baos.toByteArray();
    }

    @Override
    public byte[] decompress(byte[] compressed, int maxLength) throws DataFormatException {
        Inflater inflater = inflaterPool.get();
        inflater.reset();
        inflater.setInput(compressed);
        ByteArrayOutputStream baos = new ByteArrayOutputStream(Math.min(maxLength, Math.max(64, compressed.length * 2)));
        byte[] buffer = new byte[512];
        while (!inflater.finished()) {
            int count = inflater.inflate(buffer);
            if (count == 0) {
                if (inflater.needsInput() || inflater.needsDictionary()) {
                    throw new CorruptedFrameException("Truncated Deflate frame");
                }
                continue;
            }
            if (baos.size() + count > maxLength) {
                throw new TooLongFrameException("Uncompressed frame exceeds " + maxLength);
            }
            baos.write(buffer, 0, count);
        }
        return baos.toByteArray();
    }
}

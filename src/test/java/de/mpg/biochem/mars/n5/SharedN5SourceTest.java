/*-
 * #%L
 * Mars N5 source and reader implementations.
 * %%
 * Copyright (C) 2023 - 2026 Karl Duderstadt
 * %%
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 * 
 * 1. Redistributions of source code must retain the above copyright notice,
 *    this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 *    this list of conditions and the following disclaimer in the documentation
 *    and/or other materials provided with the distribution.
 * 
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDERS OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 * #L%
 */
package de.mpg.biochem.mars.n5;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5FSWriter;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import bdv.util.volatiles.SharedQueue;
import bdv.viewer.Source;
import de.mpg.biochem.mars.metadata.MarsBdvSource;
import de.mpg.biochem.mars.metadata.MarsOMEMetadata;
import net.imglib2.Cursor;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.Volatile;
import net.imglib2.img.Img;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.type.numeric.integer.UnsignedShortType;
import net.imglib2.view.Views;

public class SharedN5SourceTest {

	private static final int SIZE = 200;
	private static final int CHANNELS = 2;
	private static final int TIMEPOINTS = 4;

	@TempDir
	Path folder;

	private final MarsN5SourceLoader loader = new MarsN5SourceLoader();
	private final SharedQueue queue = new SharedQueue(4);
	private Path container;

	@BeforeEach
	void write() {
		// XYCT, where no pixel is zero.
		final Img<UnsignedShortType> image = ArrayImgs.unsignedShorts(SIZE, SIZE,
			CHANNELS, TIMEPOINTS);
		final Cursor<UnsignedShortType> cursor = image.localizingCursor();
		while (cursor.hasNext()) {
			cursor.fwd();
			cursor.get().set(value(cursor.getIntPosition(0), cursor.getIntPosition(
				1), cursor.getIntPosition(2), cursor.getIntPosition(3)));
		}
		container = folder.resolve("test.n5");
		try (N5FSWriter writer = new N5FSWriter(container.toString())) {
			N5Utils.save(image, writer, "Pos0", new int[] { 64, 64, 1, 1 },
				new GzipCompression());
		}
	}

	@AfterEach
	void close() {
		queue.shutdown();
		loader.close();
	}

	@Test
	void completeSourceHasEveryPixelWhileViewed() throws Exception {
		final SharedN5Source<UnsignedShortType> shared = load(1, -1);
		for (int t = 0; t < TIMEPOINTS; t++) {
			// Requests blocks, but does not wait for them.
			allValid(shared.getVolatileSource(), t);
			assertPixels(shared.getSource(), t, 1, t);
		}
	}

	@Test
	void singleTimePoint() throws Exception {
		final SharedN5Source<UnsignedShortType> shared = load(0, 2);
		for (int t = 0; t < TIMEPOINTS; t++)
			assertPixels(shared.getSource(), t, 0, 2);
		assertTrue(allValid(shared.getVolatileSource(), 0));
	}

	@Test
	void blocksReadByOneAreLoadedForTheOther() throws Exception {
		final SharedN5Source<UnsignedShortType> shared = load(1, -1);
		assertPixels(shared.getSource(), 3, 1, 3);
		// Nothing is left to read them from.
		deleteBlocks();
		assertTrue(allValid(shared.getVolatileSource(), 3));
	}

	@Test
	void unreadableBlockIsAnErrorAndCanBeReadLater() throws Exception {
		final SharedN5Source<UnsignedShortType> shared = load(1, -1);
		final Path block = container.resolve("Pos0/0/0/1/2");
		final byte[] bytes = Files.readAllBytes(block);
		Files.write(block, new byte[] { 1, 2, 3 });
		assertFalse(allValid(shared.getVolatileSource(), 2));
		assertThrows(RuntimeException.class, () -> assertPixels(shared.getSource(),
			2, 1, 2));
		Files.write(block, bytes);
		assertPixels(shared.getSource(), 2, 1, 2);
	}

	private SharedN5Source<UnsignedShortType> load(final int channel,
		final int singleTimePoint) throws Exception
	{
		final MarsBdvSource source = new MarsBdvSource("source");
		source.setN5(true);
		source.setPath(container.toString());
		source.setN5Dataset("Pos0");
		source.setChannel(channel);
		source.setSingleTimePointMode(singleTimePoint >= 0);
		if (singleTimePoint >= 0) source.setSingleTimePoint(singleTimePoint);
		return loader.loadN5SharedSource(source, new MarsOMEMetadata("record"),
			queue);
	}

	private void deleteBlocks() throws Exception {
		try (Stream<Path> files = Files.walk(container.resolve("Pos0"))) {
			for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile)
				.filter(f -> !f.getFileName().toString().endsWith(".json"))::iterator)
				Files.delete(file);
		}
	}

	private static int value(final int x, final int y, final int c,
		final int t)
	{
		return 1 + x + SIZE * y % 5000 + 10000 * c + 20000 * (t % 2) + t;
	}

	private static boolean allValid(final Source<? extends Volatile<?>> source,
		final int t)
	{
		boolean valid = true;
		final Cursor<? extends Volatile<?>> cursor = Views.flatIterable(source
			.getSource(t, 0)).cursor();
		while (cursor.hasNext())
			valid &= cursor.next().isValid();
		return valid;
	}

	private static void assertPixels(final Source<UnsignedShortType> source,
		final int t, final int channel, final int expectedT)
	{
		final RandomAccessibleInterval<UnsignedShortType> image = source.getSource(
			t, 0);
		final Cursor<UnsignedShortType> cursor = Views.flatIterable(image)
			.localizingCursor();
		while (cursor.hasNext()) {
			cursor.fwd();
			assertEquals(value(cursor.getIntPosition(0), cursor.getIntPosition(1),
				channel, expectedT), cursor.get().get());
		}
	}
}

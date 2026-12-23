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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.janelia.saalfeldlab.n5.FileSystemKeyValueAccess;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5FSWriter;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;
import org.janelia.saalfeldlab.n5.zarr.N5ZarrWriter;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueWriter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.gson.GsonBuilder;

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

/** Runs the same tests for each format a source can have. */
public class SharedN5SourceTest {

	private static final int[] CHUNK = { 64, 64, 1, 1 };

	@Nested
	class N5 extends FormatTest {

		N5() {
			super("test.n5");
		}

		@Override
		void save(final Img<UnsignedShortType> image, final String path) {
			try (N5Writer writer = new N5FSWriter(path)) {
				N5Utils.save(image, writer, "Pos0", CHUNK, new GzipCompression());
			}
		}
	}

	@Nested
	class ZarrV2 extends FormatTest {

		ZarrV2() {
			super("test.zarr");
		}

		@Override
		void save(final Img<UnsignedShortType> image, final String path) {
			try (N5Writer writer = new N5ZarrWriter(path)) {
				N5Utils.save(image, writer, "Pos0", CHUNK, new GzipCompression());
			}
		}
	}

	@Nested
	class ZarrV3 extends FormatTest {

		ZarrV3() {
			super("test.zarr");
		}

		@Override
		void save(final Img<UnsignedShortType> image, final String path) {
			try (N5Writer writer = zarrV3Writer(path)) {
				N5Utils.save(image, writer, "Pos0", CHUNK, new GzipCompression());
			}
		}
	}

	@Nested
	class ShardedZarrV3 extends FormatTest {

		ShardedZarrV3() {
			super("test.zarr");
		}

		@Override
		void save(final Img<UnsignedShortType> image, final String path)
			throws Exception
		{
			try (N5Writer writer = zarrV3Writer(path)) {
				MarsZarrWriter.saveSharded(image, writer, "Pos0", CHUNK, new int[] {
					256, 256, 1, 2 }, new GzipCompression(), 2);
			}
		}
	}

	private static N5Writer zarrV3Writer(final String path) {
		return new ZarrV3KeyValueWriter(new FileSystemKeyValueAccess(), path,
			new GsonBuilder(), true);
	}
}

abstract class FormatTest {

	private static final int SIZE = 200;
	private static final int CHANNELS = 2;
	private static final int TIMEPOINTS = 4;

	@TempDir
	Path folder;

	private final MarsN5SourceLoader loader = new MarsN5SourceLoader();
	private final SharedQueue queue = new SharedQueue(4);
	private final String name;
	private Path container;

	/** @param name of the container, with the ending of its format. */
	FormatTest(final String name) {
		this.name = name;
	}

	/** Saves an image as the dataset Pos0 of a new container. */
	abstract void save(Img<UnsignedShortType> image, String path)
		throws Exception;

	@BeforeEach
	void write() throws Exception {
		// XYCT, where no pixel is zero.
		final Img<UnsignedShortType> image = ArrayImgs.unsignedShorts(SIZE, SIZE,
			CHANNELS, TIMEPOINTS);
		final Cursor<UnsignedShortType> cursor = image.localizingCursor();
		while (cursor.hasNext()) {
			cursor.fwd();
			cursor.get().set(value(cursor.getIntPosition(0), cursor.getIntPosition(
				1), cursor.getIntPosition(2), cursor.getIntPosition(3)));
		}
		container = folder.resolve(name);
		save(image, container.toString());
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
		for (Path file : blockFiles())
			Files.delete(file);
		assertTrue(allValid(shared.getVolatileSource(), 3));
	}

	@Test
	void otherLoadersUseTheBlocksOfTheViewer() throws Exception {
		final MarsBdvSource source = source(1, -1);
		final MarsN5SourceLoader other = new MarsN5SourceLoader();
		final MarsN5SourceLoader late = new MarsN5SourceLoader();
		try {
			// Opened before the viewer.
			assertPixels(other.<UnsignedShortType> loadN5Source(source,
				new MarsOMEMetadata("record")), 0, 1, 0);
			assertPixels(load(1, -1).getSource(), 3, 1, 3);
			final Map<Path, byte[]> blocks = new HashMap<>();
			for (Path file : blockFiles()) {
				blocks.put(file, Files.readAllBytes(file));
				Files.write(file, new byte[] { 1, 2, 3 });
			}
			final Source<UnsignedShortType> shared = other.loadN5Source(source,
				new MarsOMEMetadata("another record"));
			assertPixels(shared, 3, 1, 3);

			// It can still be read when the viewer is closed, but is not used for
			// new sources.
			loader.close();
			assertPixels(shared, 3, 1, 3);
			for (MarsN5SourceLoader l : new MarsN5SourceLoader[] { other, late }) {
				final Source<UnsignedShortType> fresh = l.loadN5Source(source,
					new MarsOMEMetadata("record"));
				assertThrows(RuntimeException.class, () -> assertPixels(fresh, 3, 1,
					3));
			}
			for (Map.Entry<Path, byte[]> block : blocks.entrySet())
				Files.write(block.getKey(), block.getValue());
			assertPixels(shared, 2, 1, 2);
		}
		finally {
			other.close();
			late.close();
		}
	}

	@Test
	void blockSizeIsKnown() throws Exception {
		final int[] size = ((BlockSource) load(1, -1).getSource()).getBlockSize();
		assertTrue(size[0] > 0 && size[0] < SIZE && size[1] > 0 && size[1] < SIZE);
	}

	@Test
	void unreadableBlockIsAnErrorAndCanBeReadLater() throws Exception {
		final SharedN5Source<UnsignedShortType> shared = load(1, -1);
		final Map<Path, byte[]> blocks = new HashMap<>();
		for (Path file : blockFiles()) {
			blocks.put(file, Files.readAllBytes(file));
			Files.write(file, new byte[] { 1, 2, 3 });
		}
		assertFalse(allValid(shared.getVolatileSource(), 2));
		assertThrows(RuntimeException.class, () -> assertPixels(shared.getSource(),
			2, 1, 2));
		for (Map.Entry<Path, byte[]> block : blocks.entrySet())
			Files.write(block.getKey(), block.getValue());
		assertPixels(shared.getSource(), 2, 1, 2);
	}

	private SharedN5Source<UnsignedShortType> load(final int channel,
		final int singleTimePoint) throws Exception
	{
		return loader.loadN5SharedSource(source(channel, singleTimePoint),
			new MarsOMEMetadata("record"), queue);
	}

	private MarsBdvSource source(final int channel, final int singleTimePoint) {
		final MarsBdvSource source = new MarsBdvSource("source");
		source.setN5(true);
		source.setPath(container.toString());
		source.setN5Dataset("Pos0");
		source.setChannel(channel);
		source.setSingleTimePointMode(singleTimePoint >= 0);
		if (singleTimePoint >= 0) source.setSingleTimePoint(singleTimePoint);
		return source;
	}

	/** The files with pixels, which are all but those with the attributes. */
	private List<Path> blockFiles() throws Exception {
		try (Stream<Path> files = Files.walk(container.resolve("Pos0"))) {
			final List<Path> blocks = files.filter(Files::isRegularFile).filter(
				file -> !file.getFileName().toString().matches(
					"\\.z.*|.*\\.json")).collect(Collectors.toList());
			assertFalse(blocks.isEmpty());
			return blocks;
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

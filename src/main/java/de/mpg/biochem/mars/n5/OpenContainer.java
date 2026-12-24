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

import java.util.HashMap;
import java.util.Map;

import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.imglib2.N5Utils;

import net.imglib2.cache.img.CachedCellImg;

/**
 * An open N5 container with the images of its datasets, which keep the blocks
 * they load. Loaders share the containers of viewers, see
 * {@link MarsN5SourceLoader}.
 */
final class OpenContainer {

	// Those of viewers, by path.
	private static final Map<String, OpenContainer> VIEWED = new HashMap<>();

	private final String path;
	private final N5Reader reader;
	private final Object owner;
	private final Map<String, CachedCellImg<?, ?>> images = new HashMap<>();

	// Guarded by VIEWED.
	private int users = 1;
	private boolean outdated = false;

	private OpenContainer(final String path, final Object owner) {
		this.path = path;
		this.owner = owner;
		reader = new MarsN5ViewerReaderFun().apply(path);
	}

	/**
	 * The container a loader should use from now on.
	 *
	 * @param path path of the container.
	 * @param loader the loader.
	 * @param current the container it used until now, or null.
	 * @param forViewing whether other loaders may use it too. The blocks are then
	 *          those that were loaded since the viewer was opened, so that it shows
	 *          the current content of the files.
	 */
	static OpenContainer get(final String path, final Object loader,
		final OpenContainer current, final boolean forViewing)
	{
		synchronized (VIEWED) {
			if (forViewing) {
				if (current != null) return current.publish(loader);
			}
			else {
				final OpenContainer viewed = VIEWED.get(path);
				if (viewed != null && viewed != current) {
					viewed.users++;
					if (current != null) current.abandon();
					return viewed;
				}
				if (current != null) {
					if (!current.outdated) return current;
					current.abandon();
				}
			}
		}
		// Takes a while over the network, so not while others wait.
		final OpenContainer opened = new OpenContainer(path, loader);
		synchronized (VIEWED) {
			return forViewing ? opened.publish(loader) : opened;
		}
	}

	private OpenContainer publish(final Object loader) {
		if (owner == loader) VIEWED.putIfAbsent(path, this);
		return this;
	}

	/**
	 * Images made with it may still be in use, so it is not closed but left to the
	 * garbage collector.
	 */
	private void abandon() {
		users--;
	}

	/** Closes it if no other loader uses it. */
	void release(final Object loader) {
		synchronized (VIEWED) {
			if (owner == loader) {
				VIEWED.remove(path, this);
				outdated = true;
			}
			if (--users > 0) return;
		}
		reader.close();
	}

	/**
	 * The image of a dataset. Can be read directly and, wrapped as volatile,
	 * without waiting for blocks.
	 */
	CachedCellImg<?, ?> getImage(final String dataset) {
		synchronized (images) {
			CachedCellImg<?, ?> image = images.get(dataset);
			if (image == null) {
				try {
					image = N5Utils.openVolatile(reader, dataset);
				}
				catch (NullPointerException e) {
					// Only looked up now, since it takes another request.
					if (reader.datasetExists(dataset)) throw e;
					throw new N5Exception("There is no dataset " + dataset + " in " +
						path, e);
				}
				images.put(dataset, image);
			}
			return image;
		}
	}
}

/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

package com.here.xyz.iceberg;

import java.io.IOException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;

/**
 * Counts the bytes actually read from the wrapped file against the {@link ReadBudget} of the request.
 * If the stream of the wrapped file is {@link RangeReadable} (on S3: one bounded GET per range read), so is the counting stream, so
 * that readers which check for it (Iceberg's {@code IOUtil.readFully} for deletion vectors, the footer read of
 * {@link TailCachingInputFile}) still read a range with one bounded read instead of an open-ended sequential one.
 */
final class CountingInputFile implements InputFile {

  private final InputFile delegate;
  private final ReadBudget budget;

  CountingInputFile(InputFile delegate, ReadBudget budget) {
    this.delegate = delegate;
    this.budget = budget;
  }

  @Override
  public long getLength() {
    return delegate.getLength();
  }

  @Override
  public SeekableInputStream newStream() {
    SeekableInputStream stream = delegate.newStream();
    return stream instanceof RangeReadable ? new CountingRangeStream(stream, budget) : new CountingStream(stream, budget);
  }

  @Override
  public String location() {
    return delegate.location();
  }

  @Override
  public boolean exists() {
    return delegate.exists();
  }

  private static class CountingStream extends SeekableInputStream {

    final SeekableInputStream delegate;
    final ReadBudget budget;

    private CountingStream(SeekableInputStream delegate, ReadBudget budget) {
      this.delegate = delegate;
      this.budget = budget;
    }

    @Override
    public long getPos() throws IOException {
      return delegate.getPos();
    }

    @Override
    public void seek(long newPos) throws IOException {
      delegate.seek(newPos);
    }

    @Override
    public int read() throws IOException {
      int b = delegate.read();
      if (b >= 0)
        budget.addBytesRead(1);
      return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
      int n = delegate.read(b, off, len);
      if (n > 0)
        budget.addBytesRead(n);
      return n;
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }

  private static final class CountingRangeStream extends CountingStream implements RangeReadable {

    private CountingRangeStream(SeekableInputStream delegate, ReadBudget budget) {
      super(delegate, budget);
    }

    @Override
    public void readFully(long position, byte[] buffer, int offset, int length) throws IOException {
      ((RangeReadable) delegate).readFully(position, buffer, offset, length);
      budget.addBytesRead(length);
    }

    @Override
    public int readTail(byte[] buffer, int offset, int length) throws IOException {
      int n = ((RangeReadable) delegate).readTail(buffer, offset, length);
      if (n > 0)
        budget.addBytesRead(n);
      return n;
    }
  }
}

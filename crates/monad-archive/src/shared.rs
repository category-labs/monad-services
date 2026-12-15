// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::future::Future;

use eyre::{Result, WrapErr};
use tokio::runtime::Builder;
use tracing::Level;

pub(super) fn with_tracing<T>(run: impl FnOnce() -> Result<T>) -> Result<T> {
    tracing_subscriber::fmt().with_max_level(Level::INFO).init();
    run()
}

pub(super) fn with_async_runtime<Fut, T>(
    mut runtime: Builder,
    run: impl FnOnce() -> Fut,
) -> Result<T>
where
    Fut: Future<Output = Result<T>>,
{
    let runtime = runtime
        .enable_all()
        .build()
        .wrap_err("build async runtime")?;
    runtime.block_on(run())
}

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

#![allow(async_fn_in_trait)]

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use eyre::Result;

mod archive;
mod block_writer;
mod check;
mod index;
mod shared;

#[derive(Debug, Parser)]
#[command(
    version,
    about = "Archive, index, validate, and export Monad block data"
)]
struct MonadArchiveCli {
    #[command(subcommand)]
    command: MonadArchiveCliCommand,
}

#[derive(Debug, Subcommand)]
enum MonadArchiveCliCommand {
    #[command(about = "Archive blocks, receipts, and traces")]
    Archive(self::archive::MonadArchiveCliArchiveArgs),
    #[command(about = "Build and maintain archive indexes")]
    Index(self::index::MonadArchiveCliIndexArgs),
    #[command(
        about = "Archive consistency checker for validating blockchain data across multiple replicas"
    )]
    Check(self::check::MonadArchiveCliCheckArgs),
    #[command(about = "Export blocks to local files")]
    BlockWriter(self::block_writer::MonadArchiveCliBlockWriterArgs),
}

fn main() -> Result<()> {
    let mut cmd = MonadArchiveCli::command();
    let MonadArchiveCli { command } =
        MonadArchiveCli::from_arg_matches_mut(&mut cmd.get_matches_mut())
            .unwrap_or_else(|error| cmd.error(error.kind(), error).exit());
    drop(cmd);

    match command {
        MonadArchiveCliCommand::Archive(args) => self::archive::run(args),
        MonadArchiveCliCommand::Index(args) => self::index::run(args),
        MonadArchiveCliCommand::Check(args) => self::check::run(args),
        MonadArchiveCliCommand::BlockWriter(args) => self::block_writer::run(args),
    }
}

use anyhow::{Context, Result, bail};
use oxigraph::io::{LoadedDocument, RdfFormat, RdfParser};
use oxigraph::model::vocab::rdf;
use oxigraph::model::{Dataset, Graph, NamedNode, Term};
use oxttl::N3Parser;
use oxttl::n3::N3Quad;
use std::fs::File;
use std::io::{Cursor, Read};
use std::path::Path;

pub fn read_file(url: &str) -> Result<Box<dyn Read>> {
    let (document_url, fragment) = url
        .split_once('#')
        .map_or((url, None), |(document, fragment)| {
            (document, Some(fragment))
        });
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        if document_url.starts_with("https://w3c.github.io/") {
            document_url.replace("https://w3c.github.io/", "")
        } else if document_url.starts_with("https://github.com/oxigraph/oxigraph/tests/") {
            document_url.replace(
                "https://github.com/oxigraph/oxigraph/tests/",
                "oxigraph-tests/",
            )
        } else if document_url.starts_with("http://drobilla.net/sw/serd/test/") {
            document_url.replace("http://drobilla.net/sw/serd/test/", "serd-tests/")
        } else {
            bail!("Not supported url for file: {url}")
        },
    );
    let file = File::open(&path).with_context(|| format!("Failed to read {}", path.display()))?;
    if fragment.is_some() {
        // A Turtle bundle stores each virtual file as an rdf:value literal. The
        // fragment retains its extension so the regular format detection works.
        let subject = NamedNode::new(url.to_owned())?;
        for quad in RdfParser::from_format(RdfFormat::Turtle)
            .with_base_iri(document_url)?
            .for_reader(file)
        {
            let quad = quad?;
            if quad.subject == subject && quad.predicate == rdf::VALUE {
                if let Term::Literal(value) = quad.object {
                    return Ok(Box::new(Cursor::new(value.value().as_bytes().to_vec())));
                }
            }
        }
        bail!("No bundled file found for {url}");
    }
    Ok(Box::new(file))
}

pub fn read_file_to_string(url: &str) -> Result<String> {
    let mut buf = String::new();
    read_file(url)?.read_to_string(&mut buf)?;
    Ok(buf)
}

pub fn load_to_graph(
    url: &str,
    graph: &mut Graph,
    format: RdfFormat,
    base_iri: Option<&str>,
    ignore_errors: bool,
) -> Result<()> {
    let parser = RdfParser::from_format(format)
        .with_base_iri(base_iri.unwrap_or(url))?
        .for_reader(read_file(url)?)
        .with_document_loader(|url: &str, _: &[RdfFormat]| {
            Ok::<_, std::io::Error>(LoadedDocument {
                content: read_file_to_string(url)
                    .map_err(std::io::Error::other)?
                    .into_bytes(),
                url: url.into(),
                format: guess_rdf_format(url).map_err(std::io::Error::other)?,
            })
        });
    for t in parser {
        match t {
            Ok(t) => {
                graph.insert(t);
            }
            Err(e) => {
                if !ignore_errors {
                    return Err(e.into());
                }
            }
        }
    }
    Ok(())
}

pub fn load_graph(url: &str, format: RdfFormat, ignore_errors: bool) -> Result<Graph> {
    let mut graph = Graph::new();
    load_to_graph(url, &mut graph, format, None, ignore_errors)?;
    Ok(graph)
}

pub fn load_to_dataset(
    url: &str,
    dataset: &mut Dataset,
    format: RdfFormat,
    ignore_errors: bool,
    lenient: bool,
) -> Result<()> {
    let mut parser = RdfParser::from_format(format).with_base_iri(url)?;
    if lenient {
        parser = parser.lenient();
    }
    for q in parser.for_reader(read_file(url)?) {
        match q {
            Ok(q) => {
                dataset.insert(q);
            }
            Err(e) => {
                if !ignore_errors {
                    return Err(e.into());
                }
            }
        }
    }
    Ok(())
}

pub fn load_dataset(
    url: &str,
    format: RdfFormat,
    ignore_errors: bool,
    unchecked: bool,
) -> Result<Dataset> {
    let mut dataset = Dataset::new();
    load_to_dataset(url, &mut dataset, format, ignore_errors, unchecked)?;
    Ok(dataset)
}

pub fn guess_rdf_format(url: &str) -> Result<RdfFormat> {
    url.rsplit_once('.')
        .and_then(|(_, extension)| RdfFormat::from_extension(extension))
        .with_context(|| format!("Serialization type not found for {url}"))
}

pub fn load_n3(url: &str, ignore_errors: bool) -> Result<Vec<N3Quad>> {
    let mut quads = Vec::new();
    for q in N3Parser::new()
        .with_base_iri(url)?
        .with_prefix("", &format!("{url}#"))?
        .for_reader(read_file(url)?)
    {
        match q {
            Ok(q) => quads.push(q),
            Err(e) => {
                if !ignore_errors {
                    return Err(e.into());
                }
            }
        }
    }
    Ok(quads)
}

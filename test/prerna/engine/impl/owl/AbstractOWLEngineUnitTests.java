/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.engine.impl.owl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Vector;

import org.apache.jena.vocabulary.OWL;
import org.eclipse.rdf4j.model.vocabulary.RDFS;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.rio.RDFHandlerException;
import org.eclipse.rdf4j.rio.rdfxml.RDFXMLWriter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

import prerna.engine.api.IHeadersDataRow;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.rdf.engine.wrappers.WrapperManager;
import prerna.util.Utility;

/**
 * Tests the SPARQL queries that {@link AbstractOWLEngine} sends to the engine
 * of an OWL file, and how it reads the answers.
 * <p>
 * No OWL file is read. The mocks answer only the exact text of the expected
 * query, so a query with any other text gives no result and the test fails.
 */
public class AbstractOWLEngineUnitTests {

	private AbstractOWLEngine engine = null;

	@Mock
	private RDFFileRDF4JEngine bde;

	@Mock
	private RepositoryConnection rc;

	/**
	 * Creates the engine under test on a mocked database engine and connection. The
	 * two abstract methods only return and store the database engine.
	 */
	@BeforeEach
	public void setup() {
		MockitoAnnotations.openMocks(this);

		engine = new AbstractOWLEngine(bde, "eid", "ename") {
			@Override
			public RDFFileRDF4JEngine getBaseDataEngine() {
				return bde;
			}

			@Override
			public void setBaseDataEngine(RDFFileRDF4JEngine baseDataEngine) {
				this.baseDataEngine = baseDataEngine;
			}
		};

		when(bde.getRc()).thenReturn(rc);
	}

	/**
	 * A query returns the wrapper that {@link WrapperManager} creates for it on the
	 * engine of the OWL file.
	 */
	@Test
	void testQuery() throws Exception {
		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, "query")).thenReturn(irsw);

			IRawSelectWrapper result = engine.query("query");
			assertEquals(irsw, result);
		}
	}

	/**
	 * The from neighbors are the nodes that have a relationship to the given node.
	 */
	@Test
	void testGetFromNeighbors() {
		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> neighbors = new Vector<>();
			neighbors.add("testone");
			util.when(() -> Utility.getVectorOfReturn(
					"SELECT DISTINCT ?node WHERE { BIND(<physical> AS ?start) {?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} {?node ?rel ?start}}",
					bde, true)).thenReturn(neighbors);

			Vector<String> result = engine.getFromNeighbors("physical", 1);
			assertEquals("testone", result.get(0));
		}
	}

	/**
	 * The to neighbors are the nodes that the given node has a relationship to.
	 */
	@Test
	void getToNeighbors() {
		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> neighbors = new Vector<>();
			neighbors.add("testone");

			util.when(() -> Utility.getVectorOfReturn(
					"SELECT DISTINCT ?node WHERE { BIND(<physical> AS ?start) {?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} {?start ?rel ?node}}",
					bde, true)).thenReturn(neighbors);

			Vector<String> result = engine.getToNeighbors("physical", 1);
			assertEquals("testone", result.get(0));
		}
	}

	/**
	 * The neighbors of a node are its from neighbors, followed by its to neighbors.
	 */
	@Test
	void getNeighbors() {
		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> neighbors = new Vector<>();
			neighbors.add("testone");

			Vector<String> toNeighbors = new Vector<>();
			toNeighbors.add("testtwo");

			// the two queries differ only in which side of the relationship the given node
			// is on
			util.when(() -> Utility.getVectorOfReturn(
					"SELECT DISTINCT ?node WHERE { BIND(<physical> AS ?start) {?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} {?node ?rel ?start}}",
					bde, true)).thenReturn(neighbors);

			util.when(() -> Utility.getVectorOfReturn(
					"SELECT DISTINCT ?node WHERE { BIND(<physical> AS ?start) {?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} {?start ?rel ?node}}",
					bde, true)).thenReturn(toNeighbors);

			Vector<String> result = engine.getNeighbors("physical", 1);
			assertEquals("testone", result.get(0));
			assertEquals("testtwo", result.get(1));
		}
	}

	/**
	 * The OWL text is made by one export of the connection as RDF/XML.
	 */
	@Test
	void testGetOwlDef() throws RDFHandlerException, RepositoryException {
		String owlDef = engine.getOWLDefinition();

		// the mocked connection writes nothing, so the text is empty
		assertEquals("", owlDef);

		verify(rc, times(1)).export(any(RDFXMLWriter.class));
	}

	/**
	 * An OWL engine reports no path for its OWL file.
	 */
	@Test
	void testGetOwlFilePath() {
		assertNull(engine.getOwlFilePath());
	}

	/**
	 * An OWL engine has no properties, so the value of any key is null.
	 */
	@Test
	void testGetProperty() {
		assertNull(engine.getProperty("key"));
	}

	/**
	 * An OWL engine runs no insight queries and returns null for them.
	 */
	@Test
	void testExecuteInsightQuery() {
		assertNull(engine.executeInsightQuery("test", false));
	}

	/**
	 * The base URI of the nodes is the value that the OWL stores for the engine.
	 */
	@Test
	void testGetNodeBaseURI() throws Exception {
		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde,
					"SELECT DISTINCT ?entity WHERE { { <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } } LIMIT 1"))
					.thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getRawValues()).thenReturn(new Object[] { "test" });
			when(irsw.next()).thenReturn(row);
			String result = engine.getNodeBaseUri();
			assertEquals("test", result);
		}
	}

	/**
	 * The base URI of the nodes is the SEMOSS default when the OWL stores none.
	 */
	@Test
	void testGetNodeBaseURINull() throws Exception {
		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde,
					"SELECT DISTINCT ?entity WHERE { { <SEMOSS:ENGINE_METADATA> <CONTAINS:BASE_URI> ?entity } } LIMIT 1"))
					.thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(false);
			String result = engine.getNodeBaseUri();
			assertEquals("http://semoss.org/ontologies/Concept/", result);
		}
	}

	/**
	 * The concepts are all subclasses of Concept without Concept itself.
	 */
	@Test
	void testGetConcepts() {
		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> neighbors = new Vector<>();
			neighbors.add("testone");

			String query = "SELECT ?concept WHERE { {?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
					+ " Filter(?concept != <http://semoss.org/ontologies/Concept>) }";

			util.when(() -> Utility.getVectorOfReturn(query, bde, true)).thenReturn(neighbors);

			Vector<String> result = engine.getConcepts();
			assertEquals("testone", result.get(0));
		}
	}

	/**
	 * A select query on the OWL returns what the engine of the OWL file returns.
	 */
	@Test
	void testExecOntoSelectQuery() {
		String query = "foo";
		String val = "bar";

		when(bde.execQuery(query)).thenReturn(val);

		assertEquals(val, engine.execOntoSelectQuery(query));
	}

	/**
	 * An insert query on the OWL runs once on the engine of the OWL file.
	 */
	@Test
	void testOntoInsertData() {
		String query = "foo";

		engine.ontoInsertData(query);

		verify(bde, times(1)).insertData(query);
	}

	/**
	 * A remove query on the OWL runs once on the engine of the OWL file.
	 */
	@Test
	void testOntoRemoveData() {
		String query = "foo";

		engine.ontoRemoveData(query);

		verify(bde, times(1)).removeData(query);
	}

	/**
	 * The data type of a URI is the value in the first row of the type query, and
	 * the result is closed after the read.
	 */
	@Test
	void testGetDataTypes() throws Exception {
		String uri = "uri";
		// the OWL stores the data type of a column with rdfs:Class as the predicate
		String query = "SELECT DISTINCT ?TYPE WHERE { {<" + uri + "> <" + RDFS.CLASS.toString() + "> ?TYPE} }";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getValues()).thenReturn(new Object[] { "test" });
			when(irsw.next()).thenReturn(row);

			String result = engine.getDataTypes(uri);

			assertEquals("test", result);
			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The data types of many URIs come from one query and are returned as a map
	 * from URI to type.
	 */
	@Test
	void testGetDataTypesUris() throws Exception {
		String query = "SELECT DISTINCT ?NODE ?TYPE WHERE { {?NODE <http://www.w3.org/2000/01/rdf-schema#Class> ?TYPE} }"
				+
				// the BINDINGS part limits the query to the given URIs
				" BINDINGS ?NODE {(<uri>)(<uri1>)}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			// one mocked row stands for both rows and returns other values on the second
			// read
			when(row.getValues()).thenReturn(new Object[] { "foo", "bar" }).thenReturn(new Object[] { "foo1", "bar1" });
			when(irsw.next()).thenReturn(row);

			String[] uris = { "uri", "uri1" };
			Map<String, String> result = engine.getDataTypes(uris);

			assertEquals("bar", result.get("foo"));
			assertEquals("bar1", result.get("foo1"));
			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The additional data type of a URI is returned without the ADTLTYPE prefix
	 * that the OWL stores with it.
	 */
	@Test
	void testGetAdtlDataTypes() throws Exception {
		String query = "SELECT DISTINCT ?ADTLTYPE WHERE { {<uri> <http://semoss.org/ontologies/Relation/AdtlDataType> ?ADTLTYPE} }";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getValues()).thenReturn(new Object[] { "ADTLTYPE:bar" });
			when(irsw.next()).thenReturn(row);

			String result = engine.getAdtlDataTypes("uri");

			assertEquals("bar", result);
			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The additional data types of many URIs are returned as a map, also without
	 * the ADTLTYPE prefix.
	 */
	@Test
	void testGetAdtlDataTypeUris() throws Exception {
		String query = "SELECT DISTINCT ?NODE ?ADTLTYPE WHERE { {?NODE <http://semoss.org/ontologies/Relation/AdtlDataType> ?ADTLTYPE} } BINDINGS ?NODE {(<uri>)(<uri1>)}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {
			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getValues()).thenReturn(new Object[] { "foo", "ADTLTYPE:bar" });
			when(irsw.next()).thenReturn(row);

			String[] uris = { "uri", "uri1" };
			Map<String, String> result = engine.getAdtlDataTypes(uris);

			assertEquals("bar", result.get("foo"));
			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The metamodel has a node for each concept and an edge for each relationship,
	 * and both query results are closed after the read.
	 */
	@Test
	void testGetMetamodel() throws Exception {
		// the first query finds the concepts with their properties, and the second one
		// finds the relationships between concepts
		String query = "SELECT DISTINCT ?concept ?property WHERE { {?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }OPTIONAL {{?property <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains> } {?concept <http://www.w3.org/2002/07/owl#DatatypeProperty> ?property } }}";
		String query2 = "SELECT DISTINCT ?fromConceptualConcept ?rel ?toConceptualConcept WHERE { {?fromConcept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} {?toConcept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept>} {?rel <http://www.w3.org/2000/01/rdf-schema#subPropertyOf> <http://semoss.org/ontologies/Relation>} {?fromConcept ?rel ?toConcept} {?fromConcept <http://semoss.org/ontologies/Relation/Conceptual> ?fromConceptualConcept }{?toConcept <http://semoss.org/ontologies/Relation/Conceptual> ?toConceptualConcept }}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getRawValues()).thenReturn(new Object[] { "foo", "prop" });
			when(irsw.next()).thenReturn(row);

			IRawSelectWrapper irsw2 = mock(IRawSelectWrapper.class);
			when(irsw2.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row2 = mock(IHeadersDataRow.class);
			when(irsw2.next()).thenReturn(row2);
			when(row2.getValues()).thenReturn(new Object[] { "from", "rel", "to" });
			when(row2.getRawValues()).thenReturn(new Object[] { "from", "rel", "to" });

			when(instance.getRawWrapper(bde, query2)).thenReturn(irsw2);

			// the engine takes the name of a concept and of a property from their URIs
			util.when(() -> Utility.getInstanceName("foo")).thenReturn("bar");
			util.when(() -> Utility.getClassName("prop")).thenReturn("java.util.String");

			Map<String, Object[]> result = engine.getMetamodel();

			Object[] nodes = result.get("nodes");
			Object[] edges = result.get("edges");

			assertNotNull(nodes[0]);
			assertNotNull(edges[0]);
			verify(irsw, times(1)).close();
			verify(irsw2, times(1)).close();
		}
	}

	/**
	 * An OWL engine has no file with the positions of the tables.
	 */
	@Test
	void testGetPositionFile() {
		assertNull(engine.getOwlPositionFile());
	}

	/**
	 * An OWL engine has no query interpreter.
	 */
	@Test
	void testGetQueryInterpreter() {
		assertNull(engine.getQueryInterpreter());
	}

	/**
	 * An OWL engine is always basic.
	 */
	@Test
	void testIsBasic() {
		assertTrue(engine.isBasic());
	}

	/**
	 * An OWL engine stays basic when it is set to not be basic.
	 */
	@Test
	void testSetBasic() {
		engine.setBasic(false);
		assertTrue(engine.isBasic());
	}

	/**
	 * The pixel names of the concepts are the values that the query for them
	 * returns.
	 */
	@Test
	void testGetPixelConcepts() {
		String query = "SELECT ?pixelName WHERE {"
				+ " {?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ " {?concept <http://semoss.org/ontologies/Relation/Pixel> ?pixelName }" + " }";
		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> list = new Vector<>();
			list.add("list");

			util.when(() -> Utility.getVectorOfReturn(query, bde, false)).thenReturn(list);

			List<String> result = engine.getPixelConcepts();

			assertEquals("list", result.get(0));
		}
	}

	/**
	 * The pixel selectors of a concept are its own name, followed by one selector
	 * for each property with the concept, two underscores and the name of the
	 * property.
	 */
	@Test
	void testGetPixelSelectors() {
		String cpi = "cpi";
		// the first query finds the concept itself, unless it is marked as a concept
		// without data
		String query = "SELECT DISTINCT ?pixelName WHERE { " + " BIND(<http://semoss.org/ontologies/Concept/" + cpi
				+ "> as ?concept) " + " {?concept <http://semoss.org/ontologies/Relation/Pixel> ?pixelName }"
				+ " FILTER NOT EXISTS {?concept <http://www.w3.org/2000/01/rdf-schema#domain> \"noData\" }" + " }";

		// the second query finds the properties of the concept
		String query2 = "SELECT DISTINCT ?pixelName WHERE {  BIND(<http://semoss.org/ontologies/Concept/cpi> as ?concept)  {?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }  {?property <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains>}  {?concept <http://www.w3.org/2002/07/owl#DatatypeProperty> ?property}  {?property <http://semoss.org/ontologies/Relation/Pixel> ?pixelName} }";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			Vector<String> vector2 = new Vector<>();
			vector2.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, false)).thenReturn(vector);
			util.when(() -> Utility.getVectorOfReturn(query2, bde, true)).thenReturn(vector2);
			util.when(() -> Utility.getClassName("test")).thenReturn("testName");

			List<String> result = engine.getPixelSelectors(cpi);
			assertEquals("test", result.get(0));
			assertEquals("cpi__testName", result.get(1));
		}
	}

	/**
	 * The pixel selectors of the properties have the name of the concept, two
	 * underscores and the name of the property.
	 */
	@Test
	void testGetPropertyPixelSelectors() {
		String cpi = "cpi";
		String query = "SELECT DISTINCT ?pixelName WHERE {  BIND(<http://semoss.org/ontologies/Concept/cpi> as ?concept)  {?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }  {?property <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains>}  {?concept <http://www.w3.org/2002/07/owl#DatatypeProperty> ?property}  {?property <http://semoss.org/ontologies/Relation/Pixel> ?pixelName} }";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, false)).thenReturn(vector);

			List<String> result = engine.getPropertyPixelSelectors(cpi);
			assertEquals("cpi__test", result.get(0));
		}
	}

	/**
	 * The physical concepts are all subclasses of Concept without Concept itself.
	 */
	@Test
	void testPhysicalConcpets() {
		String query = "SELECT ?concept WHERE {"
				+ "{?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ "Filter(?concept != <http://semoss.org/ontologies/Concept>)" + "}";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, true)).thenReturn(vector);

			List<String> result = engine.getPhysicalConcepts();
			assertEquals("test", result.get(0));
		}
	}

	/**
	 * The physical relationships are the rows with the start, the end and the URI
	 * of each relationship between two concepts.
	 */
	@Test
	void testGetPhysicalRelationships() {
		String query = "SELECT DISTINCT ?start ?end ?rel WHERE { "
				+ "{?start <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ "{?end <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ "{?rel <" + RDFS.SUBPROPERTYOF + "> <http://semoss.org/ontologies/Relation>} " + "{?start ?rel ?end}"
				+ "Filter(?rel != <" + RDFS.SUBPROPERTYOF + ">)"
				+ "Filter(?rel != <http://semoss.org/ontologies/Relation>)" + "}";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String[]> vector = new Vector<>();
			vector.add(new String[] { "test" });
			util.when(() -> Utility.getVectorArrayOfReturn(query, bde, true)).thenReturn(vector);

			List<String[]> result = engine.getPhysicalRelationships();
			assertEquals("test", result.get(0)[0]);
		}
	}

	/**
	 * The property URIs of a concept are the values that the query for its
	 * properties returns.
	 */
	@Test
	void testGetPropertyUris4PhysicalUri() {
		String physicalUri = "uri";
		String query = "SELECT DISTINCT ?property WHERE { " + "BIND(<" + physicalUri + "> AS ?concept) "
				+ "{?concept <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> } "
//					+ "{?property <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains>} "
				+ "{?concept <http://www.w3.org/2002/07/owl#DatatypeProperty> ?property} " + "}";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, true)).thenReturn(vector);

			List<String> result = engine.getPropertyUris4PhysicalUri(physicalUri);
			assertEquals("test", result.get(0));
		}
	}

	/**
	 * The physical URI of a property selector is found by its pixel URI, which has
	 * the name of the property before the name of the concept.
	 */
	@Test
	void testGetPhysicalUriFromPixelSelectors() {
		String pixelSelector = "foo__bar";
		String query = "SELECT DISTINCT ?property WHERE {  BIND(<http://semoss.org/ontologies/Relation/Contains/bar/foo> as ?pixelName)  {?property <http://semoss.org/ontologies/Relation/Pixel> ?pixelName }  }";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, true)).thenReturn(vector);

			String result = engine.getPhysicalUriFromPixelSelector(pixelSelector);
			assertEquals("test", result);
		}
	}

	/**
	 * The pixel URI of a concept is the one that the OWL stores for its physical
	 * URI.
	 */
	@Test
	void testGetConceptPixelUriFromPhysicalUri() {
		String physicalUri = "uri";

		String query = "SELECT DISTINCT ?pixel WHERE {  BIND(<uri> as ?physicalUri)  {?physicalUri <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> } {?physicalUri <http://semoss.org/ontologies/Relation/Pixel> ?pixel }  }";

		try (MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {
			Vector<String> vector = new Vector<>();
			vector.add("test");
			util.when(() -> Utility.getVectorOfReturn(query, bde, true)).thenReturn(vector);

			String result = engine.getConceptPixelUriFromPhysicalUri(physicalUri);
			assertEquals("test", result);
		}
	}

	/**
	 * The pixel URI of a property is returned when it ends with the same name as
	 * the pixel URI of its concept, and the result is closed after the read.
	 */
	@Test
	void testGetPropertyPixelUriFromPhysicalUri() throws Exception {
		String concept = "concept";
		String physical = "physical";

		String query = "SELECT DISTINCT ?pixel ?parentPixel WHERE { " + " BIND(<" + physical
				+ "> as ?propertyPhysicalUri) " + " BIND(<" + concept + "> as ?conceptPhysicalUri) "
				+ " {?conceptPhysicalUri <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ " {?conceptPhysicalUri <http://semoss.org/ontologies/Relation/Pixel> ?parentPixel } "
				+ " {?propertyPhysicalUri <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains>} "
				+ "	{?conceptPhysicalUri <http://www.w3.org/2002/07/owl#DatatypeProperty> ?propertyPhysicalUri} "
				+ " {?propertyPhysicalUri <http://semoss.org/ontologies/Relation/Pixel> ?pixel } " + " }";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(() -> WrapperManager.getInstance()).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getRawValues()).thenReturn(new Object[] { "prop", "parent" });
			when(irsw.next()).thenReturn(row);

			// the pixel URI of a property ends with the name of its concept, so both names
			// are the same here
			util.when(() -> Utility.getInstanceName("parent")).thenReturn("foo");
			util.when(() -> Utility.getInstanceName("prop")).thenReturn("foo");

			String result = engine.getPropertyPixelUriFromPhysicalUri(concept, physical);

			assertEquals("prop", result);

			verify(irsw, times(1)).close();
		}

	}

	/**
	 * The pixel selector of a concept is only its name, and the result is closed
	 * after the read.
	 */
	@Test
	void testGetPixelSelectorsFromPhysicalUri() throws Exception {
		String physicalUri = "uri";
		String query = "SELECT DISTINCT ?pixel ?type WHERE { " + " {" + " BIND(\"concept\" as ?type) " + " BIND(<"
				+ physicalUri + "> as ?physicalUri) "
				+ " {?physicalUri <http://www.w3.org/2000/01/rdf-schema#subClassOf> <http://semoss.org/ontologies/Concept> }"
				+ " {?physicalUri <http://semoss.org/ontologies/Relation/Pixel> ?pixel } " + " }" + " UNION " + "	{"
				+ " BIND(\"property\" as ?type) " + " BIND(<" + physicalUri + "> as ?physicalUri) "
				+ " {?physicalUri <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://semoss.org/ontologies/Relation/Contains> }"
				+ " {?physicalUri <http://semoss.org/ontologies/Relation/Pixel> ?pixel } " + "	}" + " }";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class);
				MockedStatic<Utility> util = Mockito.mockStatic(Utility.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(WrapperManager::getInstance).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			// the second column says what the URI is: a concept or a property
			when(row.getRawValues()).thenReturn(new Object[] { "prop", "concept" });
			when(irsw.next()).thenReturn(row);

			util.when(() -> Utility.getInstanceName("prop")).thenReturn("foo");

			String result = engine.getPixelSelectorFromPhysicalUri(physicalUri);

			assertEquals("foo", result);

			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The conceptual name is the value in the first column of the first row, and
	 * the result is closed after the read.
	 */
	@Test
	void testGetConceptualNames() throws Exception {
		String physicalUri = "uri";
		String query = "SELECT DISTINCT ?conceptual WHERE { " + "BIND(<" + physicalUri + "> AS ?uri) " + "{?uri <"
				+ "http://semoss.org/ontologies/Relation/Conceptual" + "> ?conceptual } " + "}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(WrapperManager::getInstance).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getValues()).thenReturn(new Object[] { "concept", "second" });
			when(irsw.next()).thenReturn(row);

			String result = engine.getConceptualName(physicalUri);

			assertEquals("concept", result);

			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The logical names are the values of all rows, and the result is closed after
	 * the read.
	 */
	@Test
	void getLogicalNames() throws Exception {
		String physicalUri = "uri";
		String query = "SELECT DISTINCT ?logical WHERE { " + "BIND(<" + physicalUri + "> AS ?uri) " + "{?uri <"
				+ OWL.sameAs.toString() + "> ?logical } " + "}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(WrapperManager::getInstance).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			// one mocked row stands for both rows and returns another value on the second
			// read
			when(row.getValues()).thenReturn(new Object[] { "val" }).thenReturn(new Object[] { "val2" });
			when(irsw.next()).thenReturn(row).thenReturn(row);

			Set<String> result = engine.getLogicalNames(physicalUri);

			assertTrue(result.contains("val"));
			assertTrue(result.contains("val2"));

			verify(irsw, times(1)).close();
		}
	}

	/**
	 * The description is the value in the first column of the first row, and the
	 * result is closed after the read.
	 */
	@Test
	void testGetDescription() throws Exception {
		String physicalUri = "uri";
		String query = "SELECT DISTINCT ?description WHERE { " + "BIND(<" + physicalUri + "> AS ?uri) " + "{?uri <"
				+ RDFS.COMMENT.toString() + "> ?description } " + "}";

		try (MockedStatic<WrapperManager> wm = Mockito.mockStatic(WrapperManager.class)) {

			WrapperManager instance = mock(WrapperManager.class);
			wm.when(WrapperManager::getInstance).thenReturn(instance);
			IRawSelectWrapper irsw = mock(IRawSelectWrapper.class);
			when(instance.getRawWrapper(bde, query)).thenReturn(irsw);

			when(irsw.hasNext()).thenReturn(true).thenReturn(false);
			IHeadersDataRow row = mock(IHeadersDataRow.class);
			when(row.getValues()).thenReturn(new Object[] { "concept", "second" });
			when(irsw.next()).thenReturn(row);

			String result = engine.getDescription(physicalUri);

			assertEquals("concept", result);

			verify(irsw, times(1)).close();
		}
	}

}

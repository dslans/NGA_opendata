import React from 'react';
import styled from 'styled-components';

const Container = styled.div`
  max-width: 1200px;
  margin: 0 auto;
  padding: ${props => props.theme.spacing['2xl']} ${props => props.theme.spacing.md};
`;

const Title = styled.h1`
  font-size: 2rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const ComingSoonCard = styled.div`
  background: white;
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.lg};
  padding: ${props => props.theme.spacing['3xl']};
  text-align: center;
`;

const ComingSoonDescription = styled.p`
  font-size: 1.1rem;
  line-height: 1.6;
  color: ${props => props.theme.colors.textLight};
`;

const ArtworkDetail = () => {
  return (
    <Container>
      <Title>Artwork Details</Title>
      
      <ComingSoonCard>
        <ComingSoonDescription>
          Individual artwork detail pages are coming soon! This will include detailed 
          information about each piece, high-resolution images, historical context, 
          and related artworks.
        </ComingSoonDescription>
      </ComingSoonCard>
    </Container>
  );
};

export default ArtworkDetail;
